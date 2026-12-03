"""Output steps: writing tables to disk and loading/exporting Emme networks."""

import os

import geopandas as gpd


# --------------------------------------------------------------------------- #
# Per-period files
# --------------------------------------------------------------------------- #
def write_transit_segments_csv(transit_segments, time_period, file_system):
    """Write shapefiles/<P>/<P>_transit_segments.csv (with the pandas index)."""
    transit_segments.to_csv(
        os.path.join(file_system.shapefile_dir/time_period, time_period + "_transit_segments.csv")
    )


def write_period_shapefiles(model_links, model_nodes, time_period, file_system):
    """Write shapefiles/<P>/<P>_junctions.shp and <P>_edges.shp.

    Sets geopandas' io_engine to "fiona" (pyogrio caused an error here).
    The edges are written with a fresh 0..n-1 index; the caller's
    model_links is not changed.
    """
    # using pyogrio driver was causing an error here.
    # but need to use it earlier to import from file gdb.
    gpd.options.io_engine = "fiona"

    model_nodes.to_file(file_system.shapefile_dir/time_period/f"{time_period}_junctions.shp",
        driver="ESRI Shapefile",
    )

    model_links = model_links.reset_index(drop=True)
    model_links.to_file(file_system.shapefile_dir/time_period/f"{time_period}_edges.shp",
        driver="ESRI Shapefile",
    )
