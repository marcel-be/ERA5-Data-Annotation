##########################################################################################################
# Download ERA5 data from the Climate Data Store (CDS) of the Copernicus project
# Uses the CDS API (package ecmwfr) to fetch one file per variable and year.
#
# Before the first download:
# - create a CDS account (https://cds.climate.copernicus.eu)
# - accept the licences of "ERA5 hourly data on single levels" and
#   "ERA5 hourly data on pressure levels" on the CDS website
# - store your personal access token once with wf_set_key() (see below)

library(ecmwfr)
source("ERA5_function_libs.r")   # path to the function file

## Store your CDS token ONCE in the keychain of your computer by running this
## line in the console (do not save your token in this script, especially if
## you share or publish it):
# wf_set_key(key = "your-personal-access-token")

output_dir <- "path/to/your/ERA5/folder"
dir.create(output_dir, showWarnings = FALSE, recursive = TRUE)


## The following are EXAMPLES:
years_to_download <- 2017:2024


## Area to download (bounding box: N, W, S, E in degrees)
## Default: the box around all points of your GPS data, plus a buffer.
## The box is rounded outwards to multiples of 0.25 degrees (the ERA5 grid),
## so that the CDS delivers the original grid values.
## The larger the box, the larger and slower the download.
gps_csv     <- "path/to/your/tracking_data.csv"         # your GPS data
coords_cols <- c("location_long", "location_lat")      # your longitude / latitude columns (WGS84)
track_data <- data.table::fread(gps_csv, select = coords_cols)   # reads only these two columns
bounding_box <- era5_area(
  track_data,
  coordsCol  = coords_cols,
  buffer_deg = 0.5                                     # buffer around the points in degrees (0.5 = about 35-55 km)
)
rm(track_data)

## Optional: enter the box by hand instead (overwrites the box from the GPS data).
## Use multiples of 0.25; otherwise the CDS interpolates the data to a shifted grid.
## Example: Western Europe from Spain to Germany.
# bounding_box <- c(N = 54.5, W = -10.25, S = 36, E = 17.5)

bounding_box

# Define all download jobs (one variable per file)
all_jobs <- list(
  list(variables = c("10m_u_component_of_wind"),
       dataset = "reanalysis-era5-single-levels", dataset_type_name = "sl_wind_u_10m"),
  list(variables = c("100m_u_component_of_wind"),
       dataset = "reanalysis-era5-single-levels", dataset_type_name = "sl_wind_u_100m"),
  list(variables = c("10m_v_component_of_wind"),
       dataset = "reanalysis-era5-single-levels", dataset_type_name = "sl_wind_v_10m"),
  list(variables = c("100m_v_component_of_wind"),
       dataset = "reanalysis-era5-single-levels", dataset_type_name = "sl_wind_v_100m"),
  list(variables = c("total_precipitation"),
       dataset = "reanalysis-era5-single-levels", dataset_type_name = "sl_surface_prec"),
  list(variables = c("2m_temperature"),
       dataset = "reanalysis-era5-single-levels", dataset_type_name = "sl_surface_temp"),
  list(variables = c("mean_sea_level_pressure"),
       dataset = "reanalysis-era5-single-levels", dataset_type_name = "sl_surface_pressure"),
  list(variables = c("geopotential"),
       dataset = "reanalysis-era5-single-levels", dataset_type_name = "sl_surface_geopot"),
  list(variables = c("geopotential"),
       dataset = "reanalysis-era5-pressure-levels", dataset_type_name = "pl_geopot", pressure_levels = c("900")),
  list(variables = c("temperature"),
       dataset = "reanalysis-era5-pressure-levels", dataset_type_name = "pl_temp", pressure_levels = c("900"))
)


# Create the full list of jobs to do by combining years and job types
jobs_to_do <- list()
for (year in years_to_download) {
  for (job_template in all_jobs) {
    new_job <- job_template
    new_job$year <- year # Add the year to the job description
    jobs_to_do <- append(jobs_to_do, list(new_job))
  }
}

max_retries <- 3
retry_count <- 0

# Execute Download; Retry Download in case it crashes. The "Jobs" take control of what is already downloaded.

while (length(jobs_to_do) > 0 && retry_count <= max_retries) {

  if (retry_count > 0) {
    cat(paste("--- ATTEMPTING RETRY", retry_count, "OF", max_retries, "FOR", length(jobs_to_do), "FAILED JOBS ---\n"))
    # Wait a few minutes before retrying to let server issues potentially resolve
    Sys.sleep(300) # Pause for 5 minutes
  }

  failed_jobs_this_round <- list() # To store failures from the current attempt

  # Loop through the list of jobs that need to be done
  for (job in jobs_to_do) {

    # Call the download function, returns TRUE or FALSE
    success <- download_era5_data(
      year              = job$year,
      variables         = job$variables,
      dataset           = job$dataset,
      dataset_type_name = job$dataset_type_name,
      pressure_levels   = job$pressure_levels,
      output_dir        = output_dir,
      area              = bounding_box
    )

    # If the download failed, add the job to the list of failures
    if (!success) {
      failed_jobs_this_round <- append(failed_jobs_this_round, list(job))
    }

    # Add a small delay between requests to be nice to the server
    Sys.sleep(10) # Pause for 10 seconds
  }

  # After trying all jobs, update the list for the next round
  jobs_to_do <- failed_jobs_this_round
  retry_count <- retry_count + 1
}

# Summary:
if (length(jobs_to_do) == 0) {
  cat("Success! All jobs were completed successfully.\n")
} else {
  cat("The following", length(jobs_to_do), "jobs failed after", max_retries, "retries:\n")
  for (failed_job in jobs_to_do) {
    cat("  - Year:", failed_job$year, "| Batch:", failed_job$dataset_type_name, "\n")
  }
}
