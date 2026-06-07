# Big_Data_Project_4
# AIS Collision Detection: Methodology & Technical Report

## Executive Summary

This is the code for the Big Data course 2026 exam. It includes the main Python code as well as the files needed to run the code using Docker.


## 1. Problem Definition

### Objective
Identify pairs of vessels that came dangerously close (≤500 m) within a 50 nm radius study area, filtered to eliminate:
- GPS anomalies (impossible speeds, jumps)
- Stationary vessels (docked, anchored, loitering)

---

## 2. Data Cleaning

Firstly, the rows with null values in required fields were cleaned (MMSI, coordinates, timestamps). Then, only the data from the defined date range was selected. Finally, the validity of the coordinate values themselves were checked.

To pick out only the needed ships, ships using A and B class transponders were picked out, since they are the most commonly used. Then, only the ships with statuses indicating movement were kept. Afterwards, GPS jumps were calculated, rows indicating unusual speeds were removed. Then it was possible to accurately filter out ships that are within the defined area. And lastly, only ships with a high enough speed as their nth percentile were kept. The percentile was set to be the 90th percentile and speed was set at 8 knots, after some testing and research. This was done in order to filter out ships that were docked or anchored, but forgot to change their navigational status.

---
## 3. Collision Detection

Collision detection was done by firstly joining a data on itself. To avoid duplication, the data was ordered by MMSI. The join was also done only on the rows that were within the set time window. Next, the distances between the pings were calculated and the midpoint between the closest two pings was assumed to be the point of impact.

The results of the top n closest ship pairs is output into the console, as well as saved in a CSV locally. The results are visualized and also saved locally.
