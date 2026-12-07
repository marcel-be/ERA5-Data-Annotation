# ERA5 Weather Annotation for GPS Tracking Data

This repository contains R scripts to download ERA5 reanalysis weather data from the Copernicus Climate Data Store (CDS) and annotate GPS tracking data with environmental variables. Download ERA5 variables and precisely link them to your point-coordinate data (lat, lon, time) to bridge your measurements with detailed historical atmospheric conditions (point coordinates).

This version is based on the work by [Kamran Safi](https://github.com/kamransafi) and has been modified to work directly with **plain CSV files / Dataframes** and with large datasets and large ERA5 datafiles (e.g. whole Europe for migratory birds). It **does not** require `move2` or `track` objects. It uses `ncdf4` to read only the needed part of each ERA5 file, `dplyr` for data handling and `future.apply` for parallel processing.

## ⚠️ Current Limitations

*   **Yearly Files Only:** The annotation expects one file per variable and year, named `ERA5_<name>_<year>.nc` (e.g., `ERA5_sl_wind_u_10m_2023.nc`). This is the format downloaded by `request_ERA5.R`.
*   **No ERA5-Land Support:** Because ERA5-Land data is typically downloaded/provided in **monthly** batches, this script **will not** currently work with ERA5-Land data. It is optimized for ERA5 Single Levels or Pressure Levels downloaded in yearly chunks.
*   **One grid per variable:** All yearly files of one variable must cover the same area (same grid points).
*   **One variable per file** (and one pressure level per file).

## ⚠️ Bug fix (December 2026): temporal interpolation

Versions before December 2026 did **not** interpolate in time. In `.interpolate_in_time()`, the rolling join overwrote the time of the weather layer with the GPS timestamp, and the directions of the two rolling joins were swapped. As a result, every GPS point received the value of the **next full hour** (e.g. a point at 14:25 got the 15:00 value) instead of the value interpolated between 14:00 and 15:00. The spatial (bilinear) interpolation was not affected.

In addition, the old version read the time of each ERA5 layer from the layer names created by `terra` (`..._valid_time=<seconds>`). Recent versions of `terra` name the layers `u10_1`, `u10_2`, ... instead, so the old code returns **only `NA` values** with an up-to-date `terra` installation.

The annotation has therefore been rewritten (same method as in the tutorial linked below). If you annotated data with an earlier version, please re-run the annotation. The differences are usually small (ERA5 is hourly and smooth), but they are systematic (on average a shift of 30 minutes, up to one hour). The new version was tested against the corrected old version: identical values (differences < 1e-10), about 80 times faster.

## Features

*   **CSV/Dataframe Native:** Works with standard tracking data formats (CSV).
*   **Fast and memory efficient:** Each ERA5 file is read only once and only in the part that is needed: the hours around the GPS points and the window of grid points around them, in blocks of `chunk_days` days (default 31). Large files (e.g. whole Europe) and migratory birds are no problem: in winter, only the wintering area is read.
*   **Parallel Processing:** Several variables can be processed at the same time (`workers`).
*   **Resume Capability:** The download script checks for existing files and skips them, so you can interrupt and resume the download.
*   **Space + Time Interpolation:** Interpolates weather data bilinearly in space (longitude, latitude) and linearly in time to match exact GPS timestamps. Points in the last hour of a year use the 00:00 value of the next year's file. There is no interpolation between pressure levels (height).

## Prerequisites

### 1. Copernicus CDS Account
You must register with the [Copernicus Climate Data Store (CDS)](https://cds.climate.copernicus.eu), obtain your **personal access token** and accept the licences of the ERA5 datasets you want to download ("ERA5 hourly data on single levels" / "on pressure levels").

### 2. R Dependencies
Ensure you have the following packages installed:

```r
install.packages(c("ncdf4", "dplyr", "data.table", "future", "future.apply", "ecmwfr"))
```

## File Structure

The workflow consists of three main scripts:

1.  **`ERA5_function_libs.r`**: Contains all functions for downloading, reading and interpolating data.
2.  **`request_ERA5.R`**: Handles the API requests to download ERA5 NetCDF (`.nc`) files.
3.  **`annotate_ERA5.r`**: Matches the downloaded weather data to your GPS tracking CSV.

## Usage

Open the folder as an RStudio project (`ERA5-Data-Annotation.Rproj`), so that the scripts find `ERA5_function_libs.r`.

### Step 1: Prepare Your Data
Your tracking data should be a CSV file containing, at a minimum, columns for:
*   **Timestamp** in UTC (e.g., `timestamp`)
*   **Longitude** (e.g., `location_long`, WGS84)
*   **Latitude** (e.g., `location_lat`, WGS84)

### Step 2: Setup Functions
`ERA5_function_libs.r` is sourced by the other two scripts. You generally do not need to edit it.

### Step 3: Download Weather Data
Open `request_ERA5.R`:
1.  **Token**: Store your CDS token once with `wf_set_key()` in the console (do not save it in the script).
2.  **Output**: Define your `output_dir` where `.nc` files will be saved.
3.  **Area**: By default, the bounding box is derived from your GPS data (`gps_csv`, `coords_cols`): the box around all points plus a buffer (`buffer_deg`, default 0.5°), rounded outwards to the 0.25° ERA5 grid. Optionally, enter the box (N, W, S, E) by hand, in multiples of 0.25°.
4.  **Configure Jobs**: Edit `years_to_download` and the `all_jobs` list to select the variables you need (e.g., Wind, Temperature, Precipitation).

Run the script. It will download files named in the format `ERA5_[type]_[year].nc`. The CDS queue can take minutes to hours per file.

### Step 4: Annotate GPS Data
Open `annotate_ERA5.r`:
1.  **Set Paths**: Update `era5_dir` (where you downloaded the files), `input_csv` (your GPS data) and `output_csv`.
2.  **Column Mapping**: In the `annotate_era5()` call, make sure the column names match your CSV:
    ```r
    timeCol   = "timestamp",                        # Your timestamp column (UTC)
    coordsCol = c("location_long", "location_lat")  # Your Lon/Lat columns
    ```
3.  **Variables and column names**: By default, all variables found in `era5_dir` are added, named like the files (e.g. `sl_wind_u_10m`). Use `variables` and `new_names` to choose.
4.  **Parallel Settings**: `workers = 1` is safe; 2-4 is faster on most computers.

Run the script. It adds one column per variable to your data and saves the result as a CSV file. Values are in the original ERA5 units (wind m/s, temperature K, pressure Pa, geopotential m²/s²); see `attr(annotated, "era5_units")`.

## Logic Overview

### Download Logic
The download script loops through years and variable sets. It uses a `while` loop with retries to handle server timeouts or API errors. If a file already exists in the folder, it is skipped.

### Annotation Logic
For each variable:
1.  **Grid position**: For every GPS point, the four surrounding ERA5 grid points and their weights are computed (bilinear interpolation).
2.  **Hours**: For every GPS point, the full hour before and the full hour after are determined (e.g. 14:00 and 15:00 for a point at 14:25).
3.  **Read**: Each yearly file is read once, in blocks of `chunk_days` days, and only the grid points and hours needed for the points of that block.
4.  **Interpolate**: The values of the hour before and after are interpolated in space, then linearly in time (a point at 14:15 gets 3/4 of the 14:00 value and 1/4 of the 15:00 value).

## Credits & Attribution

This repository is a modified version of the work by [Kamran Safi](https://github.com/kamransafi).
The original repository can be found here: **[ERA5_move2](https://github.com/kamransafi/ERA5_move2)**.

**Modifications in this version:**
*   Removed dependencies on `move2` and `sf` objects in favour of standard dataframes.
*   Yearly download files and a download script with retries.
*   Annotation reads the NetCDF files directly with `ncdf4` (only the needed hours and grid points), instead of extracting all hours for every point.
*   Added `future.apply` implementation for parallel processing of several variables.

**Related:** the tutorial [Preparing GPS tracking data for movement analyses](https://marcel-be.github.io/movement-data-prep-tutorial/) uses the same annotation method as one step of a complete workflow (cleaning, weather, flight height, land cover, behavioural states).

## License

This repository is a modified version of [ERA5_move2](https://github.com/kamransafi/ERA5_move2), which is licensed under the GNU General Public License v3.0. This repository is therefore also licensed under the **GNU General Public License v3.0** (see `LICENSE`). Ensure you comply with the **Copernicus Climate Data Store (CDS)** terms of use when publishing data derived from ERA5.
