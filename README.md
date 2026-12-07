# ERA5 Weather Annotation for GPS Tracking Data

This repository contains R scripts to download ERA5 reanalysis weather data from the Copernicus Climate Data Store (CDS) and annotate GPS tracking data with environmental variables. Download ERA5 variables and precisely link them to your point-coordinate data (lat, lon, time) to bridge your measurements with detailed historical atmospheric conditions (point coordinates).

This version is based on the work by [Kamran Safi](https://github.com/kamransafi) and has been modified to work directly with **plain CSV files / Dataframes** and with large datasets and large ERA5 datafiles (e.g. whole Europe for migratory birds). It **does not** require `move2` or `track` objects (if your data are a `move2` or `move` object, see [Working with move2 or move objects](#working-with-move2-or-move-objects)). It uses `ncdf4` to read only the needed part of each ERA5 file, `dplyr` for data handling and `future.apply` for parallel processing.

> **Update (December 2026):** several fixes were made, mainly to the temporal interpolation.

## ⚠️ Current Limitations

- **File names:** The annotation expects one file per variable and year, named `ERA5_<name>_<year>.nc` (e.g., `ERA5_sl_wind_u_10m_2023.nc`), or per variable and month, named `ERA5_<name>_<year>_<month>.nc` (e.g., `ERA5_sl_wind_u_10m_2023_03.nc`). These are the formats downloaded by `request_ERA5.R`.
- **ERA5-Land not tested:** The scripts are written and tested for ERA5 Single Levels and Pressure Levels.
- **One variable per file** (and one pressure level per file).

## Features

- **CSV/Dataframe Native:** Works with standard tracking data formats (CSV).
- **Fast and memory efficient:** Each ERA5 file is read only once and only in the part that is needed: the hours around the GPS points and the window of grid points around them, in blocks of `chunk_days` days (default 31). Large files (e.g. whole Europe) and migratory birds are progressed fast: in winter, only the wintering area is read.
- **Parallel Processing:** Several variables can be processed at the same time (`workers`).
- **Resume Capability:** The download script checks for existing files and skips them, so you can interrupt and resume the download.
- **Yearly or monthly files:** Download one file per year (default) or, optionally, one file per month with its own area around the GPS points of that month (see below).
- **Space + Time Interpolation:** Interpolates weather data bilinearly in space (longitude, latitude) and linearly in time to match exact GPS timestamps. Points in the last hour of a year (or month) use the 00:00 value of the next file. There is no interpolation between pressure levels (height).

## Yearly or monthly files?

In `request_ERA5.R`, the setting `period` decides how the data are downloaded:

| | `period <- "year"` (default) | `period <- "month"` |
|---|---|---|
| Files | one file per variable and year | one file per variable and month (only months with GPS data) |
| Area | one box for all years (all GPS points, or entered by hand) | one box per month, around the GPS points of that month |
| Requests to the CDS | few | 12 times more; every request waits in the CDS queue (minutes to hours), so the total download time can be **longer** |
| File size | large | small (less disk space and less data in total if the animals move far) |

**When are monthly files worth it?** When the positions of your animals shift strongly during the year, e.g. **migratory birds**: a red kite breeding in Germany and wintering in Spain needs only the area around Germany in summer and only Spain in winter, instead of half of Europe for every month. For animals that stay in one region all year, keep the default (yearly files): the area hardly gets smaller, but there are many more requests.

The annotation works with both (and with a mix of both): it finds the files of each variable by their names.

## Prerequisites

### 1. Copernicus CDS Account

You must register with the [Copernicus Climate Data Store (CDS)](https://cds.climate.copernicus.eu), obtain your **personal access token (API KEY)** and accept the licences of the ERA5 datasets you want to download ("ERA5 hourly data on single levels" / "on pressure levels").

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

Save all scripts in the same folder, so that the scripts find `ERA5_function_libs.r`.

### Step 1: Prepare Your Data

Your tracking data should be a CSV file containing, at a minimum, columns for:

- **Timestamp** in UTC (e.g., `timestamp`)
- **Longitude** (e.g., `location_long`, WGS84)
- **Latitude** (e.g., `location_lat`, WGS84)

### Working with move2 or move objects

If your data are a `move2` object (package [move2](https://cran.r-project.org/package=move2), e.g. from `movebank_download_study()` or a MoveApps workflow), save them once as a CSV file in the structure above and use this file in both scripts:

```r
library(move2)
library(dplyr)

x <- my_move2_object                                 # your move2 object
# old 'move' object (package move)? convert it first:
# x <- mt_as_move2(my_move_object)

x  <- x[!sf::st_is_empty(x), ]                       # remove records without coordinates
x  <- sf::st_transform(x, 4326)                      # coordinates in WGS84 (longitude / latitude)
xy <- sf::st_coordinates(x)
track_data <- x |>
  sf::st_drop_geometry() |>
  as_tibble() |>
  mutate(location_long = xy[, "X"],
         location_lat  = xy[, "Y"],
         timestamp     = mt_time(x)) |>
  select(-any_of(mt_time_column(x)), timestamp)      # time column is now called "timestamp"
data.table::fwrite(track_data, "path/to/your/tracking_data.csv")
```

Values with units (e.g. ground speed in m/s) are written as plain numbers. To turn the annotated data back into a `move2` object:

```r
annotated_move2 <- mt_as_move2(annotated,
                               coords          = c("location_long", "location_lat"),
                               crs             = 4326,
                               time_column     = "timestamp",
                               track_id_column = "individual_local_identifier")   # your animal ID column
```

### Step 2: Setup Functions

`ERA5_function_libs.r` is sourced by the other two scripts. You generally do not need to edit it.

### Step 3: Download Weather Data

Open `request_ERA5.R`:

1.  **Token**: Store your CDS token once with `wf_set_key()` in the console (do not save it in the script).
2.  **Output**: Define your `output_dir` where `.nc` files will be saved.
3.  **Yearly or monthly files**: `period <- "year"` (default) or `"month"` (see "Yearly or monthly files?" above).
4.  **GPS data**: Set `gps_csv` and the names of your timestamp and coordinate columns (`time_col`, `coords_cols`).
5.  **Area**: By default, the bounding box is derived from your GPS data: the box around all points plus a buffer (`buffer_deg`, default 0.5°), rounded outwards to the 0.25° ERA5 grid. With `period <- "year"`, you can optionally enter the box (N, W, S, E) by hand, in multiples of 0.25°. With `period <- "month"`, one box per month is derived from the GPS data.
6.  **Configure Jobs**: Edit `years_to_download` (only for yearly files; monthly files are downloaded for all months with GPS data) and the `all_jobs` list to select the variables you need (e.g., Wind, Temperature, Precipitation).

Run the script. It will download files named `ERA5_[type]_[year].nc` (or `ERA5_[type]_[year]_[month].nc`). The CDS queue can take minutes to hours per file.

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
2.  **Hours**: For every GPS point, the full hour before and the full hour after are determined (e.g. 14:00 and 15:00 for a point at 14:15).
3.  **Read**: Each file (yearly or monthly) is read once, in blocks of `chunk_days` days, and only the grid points and hours needed for the points of that block.
4.  **Interpolate**: The values of the hour before and after are interpolated in space, then linearly in time (a point at 14:15 gets 3/4 of the 14:00 value and 1/4 of the 15:00 value).

## How to cite

Becker, M. (2026). ERA5-Data-Annotation: ERA5 weather annotation for GPS tracking data. Zenodo. https://doi.org/10.5281/zenodo.20392351

This DOI always points to the latest version; each release also has its own DOI (see the Zenodo page).

## Credits & Attribution

This repository is a modified version of the work by [Kamran Safi](https://github.com/kamransafi). The original repository can be found here: [**ERA5_move2**](https://github.com/kamransafi/ERA5_move2).

**Modifications in this version:**

- Removed dependencies on `move2` and `sf` objects in favour of standard dataframes.
- Yearly (or optionally monthly) download files and a download script with retries; the download area is derived from the GPS data.
- Annotation reads the NetCDF files directly with `ncdf4` (only the needed hours and grid points), instead of extracting all hours for every point.
- Added `future.apply` implementation for parallel processing of several variables.

**Related:** the tutorial [Preparing GPS tracking data for movement analyses](https://marcel-be.github.io/movement-data-prep-tutorial/) uses the same annotation method as one step of a complete workflow (cleaning, weather, flight height, land cover, behavioural states).

## License

This repository is a modified version of [ERA5_move2](https://github.com/kamransafi/ERA5_move2), which is licensed under the GNU General Public License v3.0. This repository is therefore also licensed under the **GNU General Public License v3.0** (see `LICENSE`). Ensure you comply with the **Copernicus Climate Data Store (CDS)** terms of use when publishing data derived from ERA5.
