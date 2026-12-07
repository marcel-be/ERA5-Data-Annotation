#### Annotate GPS data with weather data from ERA5 files ####
## The ERA5 files must be downloaded (see request_ERA5.R) and stored in one folder,
## named ERA5_<name>_<year>.nc (e.g. ERA5_sl_wind_u_10m_2018.nc).
## Each variable becomes one new column of the GPS data.

library(dplyr, warn.conflicts = FALSE)
library(data.table, warn.conflicts = FALSE)   # only for fread() / fwrite(): much faster than read.csv() for large files

## Paths: change to your own folders and files
## Data in a move2 or move object? Save them as a CSV file first, see README ("Working with move2 or move objects").
source("ERA5_function_libs.r")                        # path to the function file
era5_dir   <- "path/to/your/ERA5/folder"               # folder with the ERA5 .nc files
input_csv  <- "path/to/your/tracking_data.csv"         # your GPS data
output_csv <- "path/to/your/tracking_data_ERA5.csv"    # result


## 1. Read the GPS data
## Timestamps must be in UTC. fread() reads ISO timestamps ("2018-03-07 13:03:01") as POSIXct in UTC.
track_data <- fread(input_csv) %>%
  as_tibble()

## Optional: test run with a small part of the data first
# track_data <- track_data %>%
#   slice(seq(1, n(), by = 100))


## 2. Which variables?
## By default, all variables found in era5_dir are used.
## The column names are the short names of the files (e.g. "sl_wind_u_10m").
variables <- era5_variables_in_dir(era5_dir)
variables

## Optional: choose your own column names (same order as 'variables'), e.g.
# new_names <- c("era5_z_900", "era5_t_900", ...)
new_names <- variables


## 3. Annotate
## workers: number of variables processed at the same time (parallel).
## Each worker needs its own memory; 1 is safe, 2-4 is faster on most computers.
## chunk_days: days read from a file at once; use fewer days if memory runs short.
annotated <- annotate_era5(
  track_data,
  era5_dir   = era5_dir,
  variables  = variables,
  new_names  = new_names,
  timeCol    = "timestamp",                          # your timestamp column (UTC)
  coordsCol  = c("location_long", "location_lat"),   # your longitude / latitude columns (WGS84)
  workers    = 1,
  chunk_days = 31
)

## Units of the new columns (ERA5 units: wind m/s, temperature K, pressure Pa,
## geopotential m^2/s^2) and number of points without value
attr(annotated, "era5_units")


## 4. Save
fwrite(annotated, file = output_csv)
