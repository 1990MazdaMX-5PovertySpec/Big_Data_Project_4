#Package imports
import argparse, math, os, sys
from datetime import datetime
import csv as csv
import folium
from xml.etree.ElementTree import Element, SubElement, ElementTree, indent
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, TimestampType

#Defining values for later use
CENTER_LAT      = 55.225000
CENTER_LON      = 14.245000
RADIUS_NM       = 50.0
NM_TO_KM        = 1.852
EARTH_RADIUS_KM = 6371.0

#Collision detection parameters
TIME_WINDOW_SEC    = 120
MAX_DIST_BETWEEN_M = 500
#Filter thresholds
MAX_SPEED_KT       = 50.0
MIN_SOG_KT         = 8

#Define how much time before and after collision to look at
#And also define the date range for the analysis
TRAJ_WINDOW_MIN = 10
START_DATE      = "2021-01-01 00:00:00"
END_DATE        = "2021-12-31 23:59:59"

#Define how many collision pairs to visualise in the output
TOP_N_DEFAULT   = 100


#Haversine distance function
def haversine_col(lat1, lon1, lat2, lon2):
    dphi = F.radians(lat2 - lat1)
    dlam = F.radians(lon2 - lon1)
    a = (
        F.sin(dphi / 2) * F.sin(dphi / 2)
        + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2))
        * F.sin(dlam / 2) * F.sin(dlam / 2)
    )
    return F.lit(2.0 * EARTH_RADIUS_KM) * F.asin(F.sqrt(a))


def log(msg):
    print(f"{datetime.now().strftime('%H:%M:%S')} [INFO] {msg}")


#Main code function
def main(input_path: str, output_dir: str, top_n: int):
    #Initiate SparkSession
    spark = (
        SparkSession.builder
        .appName("AIS_Collision_Detection")
        .config("spark.sql.session.timeZone", "UTC")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    log("SparkSession started.")

    #Read the CSV files
    log(f"Reading: {input_path}")
    raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(input_path)
    )
    total_raw = raw.count()
    log(f"Total raw rows: {total_raw:,}")
    if total_raw == 0:
        print("[ERROR] File is empty or path is wrong.")
        spark.stop(); sys.exit(1)

    #Define column datatypes and filter out rows withs nulls in required fields
    ais = (
        raw.select(
            F.to_timestamp(F.col("# Timestamp"), "dd/MM/yyyy HH:mm:ss").alias("ts"),
            F.col("MMSI").cast(LongType()).alias("mmsi"),
            F.col("Latitude").cast(DoubleType()).alias("lat"),
            F.col("Longitude").cast(DoubleType()).alias("lon"),
            F.col("SOG").cast(DoubleType()).alias("sog"),
            F.col("COG").cast(DoubleType()).alias("cog"),
            F.col("Navigational status").alias("nav_status"),
            F.col("Type of mobile").alias("mobile_type"),
            F.col("Name").alias("vessel_name"),
        )
        .filter(
            F.col("ts").isNotNull()
            & F.col("mmsi").isNotNull()
            & F.col("lat").isNotNull()
            & F.col("lon").isNotNull()
        )
    )
    log(f"Rows after dropping nulls: {ais.count():,}")

    #Filter the data to be within the defined date range
    ais = ais.filter(
        (F.col("ts") >= F.lit(START_DATE).cast(TimestampType()))
        & (F.col("ts") <= F.lit(END_DATE).cast(TimestampType()))
    )
    after_date = ais.count()
    log(f"Rows after date filter: {after_date:,}")
    if after_date == 0:
        print("[ERROR] Zero rows after date filter — file dates don't overlap filter window.")
        spark.stop(); sys.exit(1)

    #Filter out rows that have coordinates within the valid ranges
    ais = ais.filter(F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180))

    #Filter out rows that only have Class A or Class B AIS transponders
    ais = ais.filter(F.col("mobile_type").isin("Class A", "Class B"))
    log(f"Rows after Class A/B filter: {ais.count():,}")

    #Define valid navigational statuses, that show that the ship is moving
    VALID_NAV_STATUSES = [
        "Engaged in fishing",
        "Under way using engine",
        "Under way sailing",
        "Constrained by her draught",
        "Power-driven vessel pushing ahead or towing alongside",
        "Restricted maneuverability",
        "Power-driven vessel towing astern",
    ]
    #Filter out the rows that show non-moving ships
    ais = ais.filter(F.col("nav_status").isin(*VALID_NAV_STATUSES))
    log(f"Rows after navigational status filter: {ais.count():,}")


    #Filter out rows with GPS jumps by computing the speed between consecutive pings
    #The threshold for the speed is defined by the MAX_SPEED_KT constant
    w_time = Window.partitionBy("mmsi").orderBy("ts")
    ais = (
        ais
        .withColumn("prev_lat", F.lag("lat", 1).over(w_time))
        .withColumn("prev_lon", F.lag("lon", 1).over(w_time))
        .withColumn("prev_ts",  F.lag("ts",  1).over(w_time))
        .withColumn(
            "implied_dist_km",
            F.when(F.col("prev_lat").isNotNull(),
                   haversine_col(F.col("prev_lat"), F.col("prev_lon"),
                                 F.col("lat"),      F.col("lon"))
            ).otherwise(F.lit(0.0))
        )
        .withColumn(
            "dt_hours",
            F.when(F.col("prev_ts").isNotNull(),
                   (F.col("ts").cast(LongType()) - F.col("prev_ts").cast(LongType())) / 3600.0
            ).otherwise(F.lit(1.0))
        )
        .withColumn(
            "implied_speed_kt",
            F.when(F.col("dt_hours") > 0,
                   (F.col("implied_dist_km") / F.lit(NM_TO_KM)) / F.col("dt_hours")
            ).otherwise(F.lit(0.0))
        )
        .filter(F.col("implied_speed_kt") <= MAX_SPEED_KT)
        .drop("prev_lat", "prev_lon", "prev_ts",
              "implied_dist_km", "dt_hours", "implied_speed_kt")
    )
    log(f"Rows after GPS anomaly filter: {ais.count():,}")

    #Calculate distance from the center of the given coordinates
    ais = ais.withColumn(
        "dist_center_km",
        haversine_col(F.lit(CENTER_LAT), F.lit(CENTER_LON),
                      F.col("lat"), F.col("lon"))
    )

    #Count the total pings within the area and outside the area for each ship
    #Filters out all ships that have at least one ping outside the area
    ping_counts = (
        ais
        .groupBy("mmsi")
        .agg(
            F.count("*").alias("total_pings"),
            F.sum(
                F.when(F.col("dist_center_km") <= RADIUS_NM * NM_TO_KM,
                       F.lit(1)).otherwise(F.lit(0))
            ).alias("in_area_pings"),
        )
        .filter(F.col("in_area_pings") == F.col("total_pings"))
        .filter(F.col("total_pings") > 0)
        .select("mmsi")
    )

    ais = ais.join(ping_counts, on="mmsi", how="inner")

    n_mmsi    = ais.select("mmsi").distinct().count()
    after_geo = ais.count()
    log(f"After area filter: {after_geo:,} rows across "
        f"{n_mmsi:,} vessels (all pings of every vessel are within {RADIUS_NM} nm)")
    if after_geo == 0:
        print(f"[ERROR] No vessels with ALL pings within {RADIUS_NM} nm of "
              f"({CENTER_LAT}, {CENTER_LON}).")
        print("        Consider using a larger radius.")
        spark.stop(); sys.exit(1)

    #Filter out vessels that have 90th percentile SOG below the defined threshold
    #It is done to filter out ships that are anchored, stationary or at the docks
    #But forgot to update the navigational status
    median_sog = (
        ais
        .groupBy("mmsi")
        .agg(F.percentile_approx("sog", 0.9).alias("percentile_sog"))
        .filter(F.col("percentile_sog") >= MIN_SOG_KT)
        .select("mmsi")
    )
    ais = ais.join(median_sog, on="mmsi", how="inner")
    log(f"Rows after median-SOG filter: {ais.count():,}")

    ais = ais.drop("dist_center_km")
    ais.cache()

    #Sanity check to assure that we are only working with moving ships
    #And a check to make sure that there are such ships
    ais_moving = (
        ais
        .filter(F.col("sog") >= MIN_SOG_KT)
        .filter(F.col("nav_status").isin(*VALID_NAV_STATUSES))
    )
    log(f"Pings eligible for collision matching (SOG ≥ {MIN_SOG_KT} kt, valid nav_status): "
        f"{ais_moving.count():,}")

    a1 = ais_moving.alias("a1")
    a2 = ais_moving.alias("a2")

    #Detect collisions by joining the table with itself
    pairs = (
        a1.join(
            a2,
            #Order to to avoid duplicate pairs
            (F.col("a1.mmsi") < F.col("a2.mmsi"))
            #Match only the pings that happened up two set time window apart
            & (F.abs(F.col("a1.ts").cast(LongType())
                     - F.col("a2.ts").cast(LongType())) <= TIME_WINDOW_SEC),
            how="inner",
        )
        .select(
            F.col("a1.ts").alias("ts1"),
            F.col("a2.ts").alias("ts2"),
            F.col("a1.mmsi").alias("mmsi1"),
            F.col("a2.mmsi").alias("mmsi2"),
            F.col("a1.lat").alias("lat1"), F.col("a1.lon").alias("lon1"),
            F.col("a2.lat").alias("lat2"), F.col("a2.lon").alias("lon2"),
            F.col("a1.vessel_name").alias("name1"),
            F.col("a2.vessel_name").alias("name2"),
            F.col("a1.sog").alias("sog1"),
            F.col("a2.sog").alias("sog2"),
        )
        .withColumn("dist_km",
                    haversine_col(F.col("lat1"), F.col("lon1"),
                                  F.col("lat2"), F.col("lon2")))
        .withColumn("dist_m", F.col("dist_km") * 1000)
        #Collision point is assumed to be the middle between closest pings
        .withColumn("collision_lat", (F.col("lat1") + F.col("lat2")) / 2)
        .withColumn("collision_lon", (F.col("lon1") + F.col("lon2")) / 2)
        .filter(F.col("dist_m") <= MAX_DIST_BETWEEN_M)
    )

    #Keep only the closest pair of pings for each ship pair
    w_pair = Window.partitionBy("mmsi1", "mmsi2").orderBy("dist_m")
    top_pairs = (
        pairs
        .withColumn("rn", F.row_number().over(w_pair))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .orderBy("dist_m")
        .limit(top_n)
        .collect()
    )

    #If no pairs are found within the defined distnce, print out the closest pair
    #Helpful for parameter tuning
    if not top_pairs:
        log("No collision pairs found within 500 m. Showing closest moving pair regardless of threshold...")
        b1 = ais_moving.alias("b1")
        b2 = ais_moving.alias("b2")
        nearest = (
            b1.join(
                b2,
                (F.col("b1.mmsi") < F.col("b2.mmsi"))
                & (F.abs(F.col("b1.ts").cast(LongType())
                         - F.col("b2.ts").cast(LongType())) <= TIME_WINDOW_SEC),
                how="inner",
            )
            .select(
                F.col("b1.ts").alias("ts1"),
                F.col("b1.mmsi").alias("mmsi1"), F.col("b2.mmsi").alias("mmsi2"),
                F.col("b1.lat").alias("lat1"), F.col("b1.lon").alias("lon1"),
                F.col("b2.lat").alias("lat2"), F.col("b2.lon").alias("lon2"),
                F.col("b1.vessel_name").alias("name1"),
                F.col("b2.vessel_name").alias("name2"),
            )
            .withColumn("dist_m",
                        haversine_col(F.col("lat1"), F.col("lon1"),
                                      F.col("lat2"), F.col("lon2")) * 1000)
            .orderBy("dist_m").limit(1).collect()
        )
        if nearest:
            r = nearest[0]
            print(f"  Closest pair: MMSI {r['mmsi1']} & {r['mmsi2']}  "
                  f"dist={r['dist_m']:.0f} m  at {r['ts1']}")
            print("  Increase MAX_DIST_BETWEEN_M in the script to capture this pair.")
        spark.stop(); sys.exit(0)

    #Check if output folder exists
    #If not, create output folder
    os.makedirs(output_dir, exist_ok=True)
    csv_path = os.path.join(output_dir, "collision_report.csv")

    #Define column names for CSV and console output
    csv_fields = [
        "rank",
        "mmsi_vessel_1", "name_vessel_1", "lat_vessel_1", "lon_vessel_1", "sog_vessel_1_kt",
        "mmsi_vessel_2", "name_vessel_2", "lat_vessel_2", "lon_vessel_2", "sog_vessel_2_kt",
        "collision_timestamp_utc",
        "collision_latitude", "collision_longitude",
        "separation_m",
    ]

    col_width = 26
    sep       = "=" * 74

    print(f"\n{sep}")
    print(f"  TOP {len(top_pairs)} COLLISION CANDIDATES")
    print(sep)

    with open(csv_path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=csv_fields)
        writer.writeheader()

        for rank, r in enumerate(top_pairs, 1):
            n1 = r["name1"] or str(r["mmsi1"])
            n2 = r["name2"] or str(r["mmsi2"])
            ts_str  = r["ts1"].strftime("%Y-%m-%d %H:%M:%S")
            c_lat   = float(r["collision_lat"])
            c_lon   = float(r["collision_lon"])
            dist_m  = float(r["dist_m"])
            s1      = float(r["sog1"] or 0)
            s2      = float(r["sog2"] or 0)

            #Print results
            print(f"\n  Rank #{rank}")
            print(f"  {'Vessel 1 MMSI':<{col_width}}: {r['mmsi1']}")
            print(f"  {'Vessel 1 Name':<{col_width}}: {n1}")
            print(f"  {'Vessel 1 Position':<{col_width}}: {float(r['lat1']):.6f}°N, {float(r['lon1']):.6f}°E")
            print(f"  {'Vessel 1 SOG':<{col_width}}: {s1:.1f} kt")
            print(f"  {'Vessel 2 MMSI':<{col_width}}: {r['mmsi2']}")
            print(f"  {'Vessel 2 Name':<{col_width}}: {n2}")
            print(f"  {'Vessel 2 Position':<{col_width}}: {float(r['lat2']):.6f}°N, {float(r['lon2']):.6f}°E")
            print(f"  {'Vessel 2 SOG':<{col_width}}: {s2:.1f} kt")
            print(f"  {'Collision Timestamp (UTC)':<{col_width}}: {ts_str}")
            print(f"  {'Collision Latitude':<{col_width}}: {c_lat:.6f}°N")
            print(f"  {'Collision Longitude':<{col_width}}: {c_lon:.6f}°E")
            print(f"  {'Separation':<{col_width}}: {dist_m:.1f} m")
            if rank < len(top_pairs):
                print(f"  {'-'*70}")

            #Write results to CSV
            writer.writerow({
                "rank":                   rank,
                "mmsi_vessel_1":          r["mmsi1"],
                "name_vessel_1":          n1,
                "lat_vessel_1":           round(float(r["lat1"]), 6),
                "lon_vessel_1":           round(float(r["lon1"]), 6),
                "sog_vessel_1_kt":        round(s1, 1),
                "mmsi_vessel_2":          r["mmsi2"],
                "name_vessel_2":          n2,
                "lat_vessel_2":           round(float(r["lat2"]), 6),
                "lon_vessel_2":           round(float(r["lon2"]), 6),
                "sog_vessel_2_kt":        round(s2, 1),
                "collision_timestamp_utc": ts_str,
                "collision_latitude":     round(c_lat, 6),
                "collision_longitude":    round(c_lon, 6),
                "separation_m":           round(dist_m, 1),
            })

    print(f"\n{sep}")
    print(f"  CSV report saved → {csv_path}")
    print(f"{sep}\n")

    #Visualize trajectories for the top pairs
    for rank, row in enumerate(top_pairs, 1):
        mmsi1        = int(row["mmsi1"])
        mmsi2        = int(row["mmsi2"])
        collision_ts = row["ts1"]
        dist_m       = float(row["dist_m"])
        name1        = row["name1"] or str(mmsi1)
        name2        = row["name2"] or str(mmsi2)
        ts_epoch     = int(collision_ts.timestamp())

        log(f"Extracting trajectory for pair {rank}: MMSI {mmsi1} & {mmsi2} "
            f"({dist_m:.0f} m apart at {collision_ts})")

        traj_rows = (
            ais
            .filter(F.col("mmsi").isin(mmsi1, mmsi2))
            .filter(F.abs(F.col("ts").cast(LongType()) - F.lit(ts_epoch))
                    <= TRAJ_WINDOW_MIN * 60)
            .select("mmsi", "ts", "lat", "lon", "sog", "cog", "vessel_name")
            .orderBy("mmsi", "ts")
            .collect()
        )
        log(f"  Trajectory points: {len(traj_rows)}")

        visualize(traj_rows, mmsi1, mmsi2, name1, name2,
                   collision_ts, dist_m, output_dir, rank)

    spark.stop()
    log("Done.")


#Function for the ship track visualization
def build_track(traj_rows, mmsi1, mmsi2):
    track = {mmsi1: [], mmsi2: []}
    for r in traj_rows:
        m = int(r["mmsi"])
        if m in track:
            track[m].append((r["ts"], float(r["lat"]), float(r["lon"]),
                             float(r["sog"] or 0)))
    for m in track:
        track[m].sort(key=lambda x: x[0])
    return track

def visualize(traj_rows, mmsi1, mmsi2, name1, name2,
              collision_ts, dist_m, output_dir, rank):
    track = build_track(traj_rows, mmsi1, mmsi2)
    plot_folium(track, mmsi1, mmsi2, name1, name2,
                 collision_ts, dist_m, output_dir, rank)

#Function to create the plot
def plot_folium(track, mmsi1, mmsi2, name1, name2,
                 collision_ts, dist_m, output_dir, rank):

    all_pts  = [p for pts in track.values() for p in pts]
    if not all_pts:
        return
    all_lats = [p[1] for p in all_pts]
    all_lons = [p[2] for p in all_pts]
    center   = [sum(all_lats) / len(all_lats), sum(all_lons) / len(all_lons)]

    m = folium.Map(location=center, zoom_start=12, tiles="CartoDB positron")
    colors_hex = {mmsi1: "#E74C3C", mmsi2: "#2980B9"}
    names_map  = {mmsi1: name1, mmsi2: name2}
    col_epoch  = collision_ts.timestamp()

    for mmsi, pts in track.items():
        if not pts:
            continue
        c       = colors_hex[mmsi]
        latlons = [(p[1], p[2]) for p in pts]

        folium.PolyLine(latlons, color=c, weight=3, opacity=0.85,
                        tooltip=f"MMSI {mmsi} – {names_map[mmsi]}").add_to(m)

        for ts, lat, lon, sog in pts:
            folium.CircleMarker(
                location=[lat, lon], radius=4, color=c,
                fill=True, fill_opacity=0.8,
                popup=folium.Popup(
                    f"<b>MMSI {mmsi}</b><br>{ts.strftime('%H:%M:%S')}<br>"
                    f"Lat {lat:.5f}  Lon {lon:.5f}<br>SOG {sog:.1f} kt",
                    max_width=200)
            ).add_to(m)

        folium.Marker(
            latlons[0],
            icon=folium.Icon(color="green", icon="play", prefix="fa"),
            tooltip=f"Start – {names_map[mmsi]}"
        ).add_to(m)

        cp = min(pts, key=lambda p: abs(p[0].timestamp() - col_epoch))
        folium.Marker(
            [cp[1], cp[2]],
            icon=folium.Icon(color="red", icon="bolt", prefix="fa"),
            tooltip=f"Collision ping – {names_map[mmsi]}"
        ).add_to(m)

    #Collision midpoint marker
    cl_pts = {}
    for mmsi, pts in track.items():
        if pts:
            cp = min(pts, key=lambda p: abs(p[0].timestamp() - col_epoch))
            cl_pts[mmsi] = (cp[1], cp[2])

    if len(cl_pts) == 2:
        mid = [(cl_pts[mmsi1][0] + cl_pts[mmsi2][0]) / 2,
               (cl_pts[mmsi1][1] + cl_pts[mmsi2][1]) / 2]
        folium.Marker(
            mid,
            icon=folium.Icon(color="orange", icon="star", prefix="fa"),
            popup=folium.Popup(
                f"<b>⚠ Rank #{rank} Collision</b><br>"
                f"{name1} (MMSI {mmsi1})<br>"
                f"{name2} (MMSI {mmsi2})<br>"
                f"Time: {collision_ts.strftime('%Y-%m-%d %H:%M:%S UTC')}<br>"
                f"Min separation: {dist_m:.1f} m",
                max_width=260)
        ).add_to(m)

    #Add a circle to show the 50 nm area
    folium.Circle(
        location=[CENTER_LAT, CENTER_LON],
        radius=RADIUS_NM * NM_TO_KM * 1000,
        color="#1ABC9C", weight=1.5, fill=False, dash_array="6",
        tooltip="50 nm study area"
    ).add_to(m)

    out = os.path.join(output_dir, f"pair_{rank:02d}_trajectories.html")
    m.save(out)
    log(f"  Interactive map → {out}")



if __name__ == "__main__":
    #Parse CMD arguments when running locally
    parser = argparse.ArgumentParser(description="AIS Collision Detector using PySpark")
    parser.add_argument("--input",  required=True,
                        help="Path to AIS CSV file(s).")
    parser.add_argument("--output", default="./collision_output",
                        help="Output directory (default: ./collision_output)")
    parser.add_argument("--top-n",  type=int, default=TOP_N_DEFAULT,
                        help=f"Number of closest collision pairs to visualise (default: {TOP_N_DEFAULT})")
    args = parser.parse_args()
    main(args.input, args.output, args.top_n)