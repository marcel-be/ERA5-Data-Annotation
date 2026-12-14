###################################################################################################
## Functions to download ERA5 data and to annotate GPS tracking data with them
##
## Files are stored as one NetCDF file per variable and year (default):
##   ERA5_<name>_<year>.nc, e.g. ERA5_sl_wind_u_10m_2018.nc
## or, optionally, per variable and month:
##   ERA5_<name>_<year>_<month>.nc, e.g. ERA5_sl_wind_u_10m_2018_03.nc
## <name> is a short name you choose for the variable when downloading.
##
## The value of a weather variable at a GPS point is interpolated
## - in space: bilinear, from the four ERA5 grid points around the point,
## - in time: linear, between the full hour before and the full hour after the
##   point (e.g. a point at 12:15 gets 3/4 of the 12:00 value and 1/4 of the
##   13:00 value).
## The files are read with the package ncdf4, and only the part of each file
## that is needed (area around the points, hours around the points) is read.
## The same method is used in the tutorial
## https://marcel-be.github.io/movement-data-prep-tutorial/
###################################################################################################

## Check packages:
required_pkgs <- c("ncdf4", "dplyr", "ecmwfr", "future", "future.apply")
missing_pkgs <- required_pkgs[!vapply(required_pkgs, requireNamespace, logical(1), quietly = TRUE)]
if (length(missing_pkgs) > 0) {
  stop(
    "The following packages are required but not installed: ",
    paste(missing_pkgs, collapse = ", "),
    call. = FALSE
  )
}


###################################################################################################
## PART 1: Download
###################################################################################################

#' Path of the ERA5 file for one variable and year (or month)
#'
#' @param dir Folder with the ERA5 files.
#' @param name Short name of the variable, e.g. "sl_wind_u_10m".
#' @param year Year (number or string).
#' @param month Optional month (1-12) for monthly files; NULL = yearly file.
#' @return File path.
era5_file <- function(dir, name, year, month = NULL) {
  period <- if (is.null(month)) year else sprintf("%s_%02d", year, as.integer(month))
  file.path(dir, paste0("ERA5_", name, "_", period, ".nc"))
}


#' Download one variable for one year (or one month) from the Climate Data Store (CDS)
#'
#' Builds and sends a request to the CDS API. Existing files are skipped, so
#' the download can simply be started again after an interruption. Handles
#' single-level and pressure-level data.
#'
#' @param year The year to download (e.g. "2019").
#' @param month Optional month (1-12). NULL (default) downloads the whole year
#' into one file; a month downloads only this month into its own file.
#' @param variables A character vector of variables to download (CDS names, e.g. "2m_temperature").
#' @param dataset The official short name of the CDS dataset, e.g. "reanalysis-era5-single-levels".
#' @param dataset_type_name Short name for this variable (e.g. "sl_wind_u_10m"). Used for the file name.
#' @param pressure_levels Optional. A character vector of pressure levels. If NULL, a single-level request is made.
#' @param output_dir The directory where the downloaded file will be saved.
#' @param area The geographic bounding box c(N, W, S, E) in degrees.
#' Use multiples of 0.25 (the ERA5 grid). Otherwise the CDS interpolates the
#' data to a shifted grid (see era5_area()).
#' @return TRUE if the file exists afterwards, FALSE if the download failed.
download_era5_data <- function(year,
                               month = NULL,
                               variables,
                               dataset,
                               dataset_type_name,
                               pressure_levels = NULL,
                               output_dir,
                               area) {

  cat("\n=======================================================\n")
  cat("--- Processing Year:", year, if (!is.null(month)) paste("| Month:", month),
      "| Batch:", dataset_type_name, "---\n")
  cat("=======================================================\n")

  full_output_path <- era5_file(output_dir, dataset_type_name, year, month)
  target_filename <- basename(full_output_path)

  if (file.exists(full_output_path)) {
    cat("File already exists, SKIPPING download:\n  ", full_output_path, "\n")
    return(TRUE)
  }

  request <- list(
    dataset_short_name = dataset,
    product_type       = "reanalysis",
    variable           = variables,
    year               = as.character(year),
    month              = if (is.null(month)) sprintf("%02d", 1:12) else sprintf("%02d", as.integer(month)),
    day                = sprintf("%02d", 1:31),   # days that do not exist (e.g. 30 February) are ignored by the CDS
    time               = sprintf("%02d:00", 0:23),
    data_format        = "netcdf",
    download_format    = "unarchived",
    area               = unname(area),
    target             = target_filename
  )
  if (!is.null(pressure_levels)) {
    request$pressure_level <- as.character(pressure_levels)
  }

  success <- tryCatch({
    cat("Submitting request to CDS (the queue can take minutes to hours) ...\n")
    ecmwfr::wf_request(
      request  = request,
      transfer = TRUE,
      path     = output_dir,
      time_out = 6 * 3600
    )
    cat("\nSUCCESS: Download complete for", target_filename, "at", format(Sys.time()), "\n")
    TRUE
  }, error = function(e) {
    cat("\nERROR: Failed to download data for this batch.\n")
    cat("  Year:", year, "\n")
    cat("  Batch:", dataset_type_name, "\n")
    cat("The error message was:", conditionMessage(e), "\n")
    FALSE
  })

  return(success)
}


#' Area of the ERA5 request derived from the GPS data
#'
#' The box around all points (plus a buffer) is enlarged to the next 0.25°
#' grid line, so that the requested area matches the original ERA5 grid.
#'
#' @param track Data frame with the GPS data.
#' @param coordsCol Names of the longitude and latitude columns (EPSG:4326).
#' @param buffer_deg Buffer around the points in degrees (default 0.5).
#' @param res Grid resolution in degrees (ERA5: 0.25).
#' @return Numeric vector c(N, W, S, E).
era5_area <- function(track, coordsCol = c("location_long", "location_lat"),
                      buffer_deg = 0.5, res = 0.25) {
  lon <- track[[coordsCol[1]]]
  lat <- track[[coordsCol[2]]]
  c(N = ceiling((max(lat, na.rm = TRUE) + buffer_deg) / res) * res,
    W = floor((min(lon, na.rm = TRUE) - buffer_deg) / res) * res,
    S = floor((min(lat, na.rm = TRUE) - buffer_deg) / res) * res,
    E = ceiling((max(lon, na.rm = TRUE) + buffer_deg) / res) * res)
}


#' Area of the ERA5 request for every month with GPS data
#'
#' For monthly downloads: one box per month, around the points of this month
#' (see era5_area()). Useful if the animals move far during the year (e.g.
#' migratory birds), so that not the whole range has to be downloaded for
#' every month.
#'
#' @param track Data frame with the GPS data.
#' @param timeCol Name of the timestamp column (POSIXct or text, UTC).
#' @param coordsCol,buffer_deg,res See era5_area().
#' @return Data frame with one row per month: year, month, N, W, S, E.
era5_area_by_month <- function(track, timeCol = "timestamp",
                               coordsCol = c("location_long", "location_lat"),
                               buffer_deg = 0.5, res = 0.25) {
  time <- track[[timeCol]]
  if (!inherits(time, "POSIXct")) time <- as.POSIXct(time, tz = "UTC")
  track %>%
    dplyr::mutate(year  = as.integer(format(time, "%Y", tz = "UTC")),
                  month = as.integer(format(time, "%m", tz = "UTC"))) %>%
    dplyr::filter(!is.na(year)) %>%
    dplyr::group_by(year, month) %>%
    dplyr::group_modify(~ dplyr::as_tibble(as.list(
      era5_area(.x, coordsCol = coordsCol, buffer_deg = buffer_deg, res = res)))) %>%
    dplyr::ungroup()  %>% 
    as.data.frame()
}


###################################################################################################
## PART 2: Annotation
###################################################################################################

#' Open an ERA5 file and describe its content
#'
#' @param file Path to an ERA5 NetCDF file.
#' @return A list: variable (name in the file, e.g. "u10"), unit, dims
#' (dimension names in storage order), lon, lat (grid coordinates), time
#' (POSIXct of every time step, UTC).
era5_info <- function(file) {
  nc <- ncdf4::nc_open(file)
  on.exit(ncdf4::nc_close(nc))
  # the weather variable is the one with a longitude, latitude and time axis
  vars <- names(nc$var)[vapply(nc$var, function(v) v$ndims >= 3, logical(1))]
  if (length(vars) != 1) {
    stop("Expected exactly one weather variable in ", basename(file), ", found: ",
         paste(vars, collapse = ", "), call. = FALSE)
  }
  v <- nc$var[[vars]]
  dims <- vapply(v$dim, function(d) d$name, character(1))
  lon_dim  <- grep("^(lon|longitude|x)$", dims, value = TRUE)
  lat_dim  <- grep("^(lat|latitude|y)$", dims, value = TRUE)
  time_dim <- grep("time", dims, value = TRUE)
  if (length(lon_dim) != 1 || length(lat_dim) != 1 || length(time_dim) != 1) {
    stop("Cannot identify longitude, latitude and time in ", basename(file), call. = FALSE)
  }
  td <- nc$dim[[time_dim]]
  # time units look like "seconds since 1970-01-01" or "hours since 1900-01-01 00:00:00.0"
  unit   <- sub("^(\\w+) since .*$", "\\1", td$units)
  origin <- as.POSIXct(sub("^\\w+ since ", "", td$units), tz = "UTC",
                       tryFormats = c("%Y-%m-%d %H:%M:%OS", "%Y-%m-%dT%H:%M:%OS", "%Y-%m-%d"))
  mult <- c(seconds = 1, minutes = 60, hours = 3600, days = 86400)[[unit]]
  list(variable = vars, unit = v$units, dims = dims,
       lon_dim = lon_dim, lat_dim = lat_dim, time_dim = time_dim,
       lon = nc$dim[[lon_dim]]$vals, lat = nc$dim[[lat_dim]]$vals,
       time = origin + td$vals * mult)
}


# Helper: order of the dimensions so that longitude, latitude and time come
# first (other dimensions, e.g. the pressure level, have length 1 and follow).
.lon_lat_time_first <- function(info) {
  first <- match(c(info$lon_dim, info$lat_dim, info$time_dim), info$dims)
  c(first, setdiff(seq_along(info$dims), first))
}


#' Position of points on a regular grid axis
#'
#' @param grid Coordinates of the grid points along one axis (ascending or
#' descending, regular spacing).
#' @param x Coordinates of the points.
#' @return Data frame with i0 (index of the grid point before the point,
#' between 1 and n-1), w (weight of the next grid point, 0-1) and outside
#' (TRUE if the point is more than half a cell outside the grid).
.grid_position <- function(grid, x) {
  n <- length(grid)
  step <- (grid[n] - grid[1]) / (n - 1)
  idx <- (x - grid[1]) / step + 1                     # fractional index
  outside <- is.na(idx) | idx < 0.5 | idx > n + 0.5
  i0 <- pmin(pmax(floor(idx), 1), n - 1)
  w  <- pmin(pmax(idx - i0, 0), 1)                    # edge: value of the edge point
  data.frame(i0 = i0, w = w, outside = outside)
}


#' Short names of all variables found in a folder of ERA5 files
#'
#' @param dir Folder with files named ERA5_<name>_<year>.nc or ERA5_<name>_<year>_<month>.nc.
#' @return Character vector of the names, e.g. "sl_wind_u_10m".
era5_variables_in_dir <- function(dir) {
  files <- list.files(dir, pattern = "^ERA5_.+_\\d{4}(_\\d{2})?\\.nc$")
  sort(unique(sub("^ERA5_(.+?)_\\d{4}(_\\d{2})?\\.nc$", "\\1", files)))
}


# Helper: all files of one variable (yearly and/or monthly) that cover the
# given times (seconds since 1970, UTC).
.era5_files_for <- function(dir, name, t) {
  # only the different days (formatting all times would be slow)
  tt <- as.POSIXct(unique(floor(t / 86400) * 86400), origin = "1970-01-01", tz = "UTC")
  years  <- unique(format(tt, "%Y", tz = "UTC"))
  months <- unique(format(tt, "%Y_%m", tz = "UTC"))
  files <- c(era5_file(dir, name, years),
             file.path(dir, paste0("ERA5_", name, "_", months, ".nc")))
  files[file.exists(files)]
}


#' Annotate points with one ERA5 variable
#'
#' Bilinear in space, linear in time (see top of this file). Works with yearly
#' and with monthly files. All files of the variable are used together, so
#' points in the last hour of a year (or month) get the 00:00 value of the next
#' file if it exists and covers the point (otherwise the value of the last
#' available hour). The files may cover different areas (e.g. monthly files
#' with one box per month).
#'
#' @param lon,lat Coordinates of the points (EPSG:4326).
#' @param time POSIXct timestamps of the points (UTC).
#' @param name Short name of the variable (part of the file name, e.g. "sl_wind_u_10m").
#' @param dir Folder with the ERA5 files.
#' @param chunk_days Number of days read from a file at once (smaller = less memory).
#' @return Numeric vector, one value per point (NA if the point lies outside
#' the files in space or time). The unit is stored as attribute "unit".
annotate_era5_variable <- function(lon, lat, time, name, dir, chunk_days = 31) {
  t_num <- as.numeric(time)
  t0 <- floor(t_num / 3600) * 3600                    # full hour before the point
  wt <- (t_num - t0) / 3600                           # weight of the next hour
  files <- .era5_files_for(dir, name, c(t0, t0 + 3600))
  if (length(files) == 0) {
    warning("No ERA5 files for '", name, "' in ", dir, call. = FALSE)
    return(rep(NA_real_, length(t_num)))
  }
  info <- lapply(files, era5_info)
  # hour -> (file, time index)
  index <- do.call(rbind, lapply(seq_along(files), function(k) {
    data.frame(file = k, t = seq_along(info[[k]]$time),
               time = as.numeric(info[[k]]$time))
  }))

  # value at the full hours t (bilinear in space); p = row of the point for each t
  value_at <- function(t, p) {
    out <- rep(NA_real_, length(t))
    pos <- match(t, index$time)
    for (k in unique(index$file[pos[!is.na(pos)]])) {
      fk <- info[[k]]
      rows <- which(!is.na(pos) & index$file[pos] == k)
      # position of the points in the grid of this file; points outside the
      # area of this file get NA
      px <- .grid_position(fk$lon, lon[p[rows]])
      py <- .grid_position(fk$lat, lat[p[rows]])
      inside <- !(px$outside | py$outside)
      rows <- rows[inside]; px <- px[inside, ]; py <- py[inside, ]
      if (length(rows) == 0) next
      nc <- ncdf4::nc_open(files[k])
      ti <- index$t[pos[rows]]
      for (grp in split(seq_along(rows), (ti - 1) %/% (24 * chunk_days))) {
        rr <- rows[grp]
        gx <- px[grp, ]; gy <- py[grp, ]
        # only read the hours and the window of grid points around the points
        # of this block (e.g. only Spain in winter for a migratory bird)
        ts <- min(ti[grp]); te <- max(ti[grp])
        xs <- min(gx$i0); xe <- max(gx$i0) + 1
        ys <- min(gy$i0); ye <- max(gy$i0) + 1
        start <- count <- rep(1L, length(fk$dims))
        names(start) <- names(count) <- fk$dims
        start[c(fk$lon_dim, fk$lat_dim, fk$time_dim)] <- c(xs, ys, ts)
        count[c(fk$lon_dim, fk$lat_dim, fk$time_dim)] <- c(xe - xs + 1, ye - ys + 1, te - ts + 1)
        a <- ncdf4::ncvar_get(nc, fk$variable, start = start, count = count,
                              collapse_degen = FALSE)
        # keep only longitude, latitude and time (in this order); reorder the
        # axes only if necessary, because reordering makes a copy in memory
        perm <- .lon_lat_time_first(fk)
        if (!identical(perm, seq_along(perm))) a <- aperm(a, perm)
        dim(a) <- count[c(fk$lon_dim, fk$lat_dim, fk$time_dim)]
        i <- gx$i0 - xs + 1; j <- gy$i0 - ys + 1; tt <- index$t[pos[rr]] - ts + 1
        wx <- gx$w; wy <- gy$w
        out[rr] <- a[cbind(i, j, tt)]         * (1 - wx) * (1 - wy) +
                   a[cbind(i + 1, j, tt)]     * wx       * (1 - wy) +
                   a[cbind(i, j + 1, tt)]     * (1 - wx) * wy +
                   a[cbind(i + 1, j + 1, tt)] * wx       * wy
      }
      ncdf4::nc_close(nc)
    }
    out
  }
  # hour before and hour after in ONE pass, so every file is read only once
  n <- length(t0)
  v <- value_at(c(t0, t0 + 3600), c(seq_len(n), seq_len(n)))
  v0 <- v[seq_len(n)]
  v1 <- v[n + seq_len(n)]
  v1[wt == 0] <- v0[wt == 0]                 # point exactly on the full hour
  v1[is.na(v1)] <- v0[is.na(v1)]             # last hour of the last year:
  v0[is.na(v0)] <- v1[is.na(v0)]             #   use the hour that is available
  out <- v0 + (v1 - v0) * wt
  attr(out, "unit") <- gsub("**", "^", info[[1]]$unit, fixed = TRUE)   # "m s**-1" -> "m s^-1"
  out
}


#' Annotate GPS data with several ERA5 variables
#'
#' Calls annotate_era5_variable() for every variable and adds the results as
#' new columns. With workers > 1, the variables are processed in parallel
#' (package future).
#'
#' @param track Data frame with the GPS data (e.g. read from a CSV file).
#' @param era5_dir Folder with the ERA5 files (ERA5_<name>_<year>.nc).
#' @param variables Short names of the variables to add (e.g. "sl_wind_u_10m").
#' Default: all variables found in era5_dir.
#' @param new_names Names of the new columns (same order as variables).
#' Default: the short names.
#' @param timeCol Name of the timestamp column (POSIXct or text, UTC).
#' @param coordsCol Names of the longitude and latitude columns (EPSG:4326).
#' @param workers Number of variables processed at the same time.
#' @param chunk_days Number of days read from a file at once. Memory needed per
#' block: grid points east-west x north-south x hours x 8 bytes (whole Europe,
#' 31 days: about 250 MB). Use fewer days if memory runs short.
#' @return The GPS data (tibble) with one new column per variable. A table of
#' the units and of the number of missing values is stored as attribute
#' "era5_units".
annotate_era5 <- function(track,
                          era5_dir,
                          variables = era5_variables_in_dir(era5_dir),
                          new_names = variables,
                          timeCol = "timestamp",
                          coordsCol = c("location_long", "location_lat"),
                          workers = 1,
                          chunk_days = 31) {
  if (length(variables) == 0) stop("No ERA5 files found in ", era5_dir, call. = FALSE)
  if (length(new_names) != length(variables)) {
    stop("'new_names' must have the same length as 'variables'.", call. = FALSE)
  }
  track <- dplyr::as_tibble(track)
  missing_cols <- setdiff(c(timeCol, coordsCol), names(track))
  if (length(missing_cols) > 0) {
    stop("Column(s) not found in the GPS data: ", paste(missing_cols, collapse = ", "), call. = FALSE)
  }
  time <- track[[timeCol]]
  if (!inherits(time, "POSIXct")) time <- as.POSIXct(time, tz = "UTC")
  lon <- track[[coordsCol[1]]]
  lat <- track[[coordsCol[2]]]

  run_one <- function(i) annotate_era5_variable(lon, lat, time, variables[i], era5_dir,
                                                chunk_days = chunk_days)
  t_start <- Sys.time()
  if (workers > 1) {
    old_plan <- future::plan(future::multisession, workers = workers)
    on.exit(future::plan(old_plan), add = TRUE)
    res <- future.apply::future_lapply(seq_along(variables), run_one, future.seed = TRUE)
  } else {
    res <- lapply(seq_along(variables), function(i) {
      message("  ", variables[i], " ...")
      run_one(i)
    })
  }
  names(res) <- new_names
  track <- dplyr::bind_cols(track, dplyr::as_tibble(lapply(res, as.numeric)))

  units <- dplyr::tibble(
    column  = new_names,
    unit    = vapply(res, function(v) {
      u <- attr(v, "unit"); if (is.null(u)) NA_character_ else u
    }, character(1)),
    missing = vapply(res, function(v) sum(is.na(v)), numeric(1))
  )
  message("Annotated ", format(nrow(track), big.mark = ","), " points with ",
          length(variables), " ERA5 variables in ",
          round(as.numeric(difftime(Sys.time(), t_start, units = "mins")), 1), " min.")
  if (any(units$missing > 0)) {
    message("Points without ERA5 value (outside the files in space or time): ",
            paste0(units$column[units$missing > 0], " = ", units$missing[units$missing > 0],
                   collapse = ", "))
  }
  attr(track, "era5_units") <- units
  track
}
