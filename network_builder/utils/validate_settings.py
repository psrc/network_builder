from pydantic import BaseModel, field_validator, model_validator, validator
from typing import List, Optional
import typing
from pathlib import Path


class ValidateSettings(BaseModel):
    # Data sources
    data_source_type: str
    export_to_file_gdb: bool
    sde_schema: str
    use_sqlalchemy: typing.Any = None
    server: typing.Any = None
    database: typing.Any = None
    version: typing.Any = None
    file_gdb_path: typing.Any = None
    # data_source_type "parquet": folder with one <layer>.parquet per table
    # in tables_config.yaml (relative to the configs folder).
    parquet_dir: typing.Any = None

    # Standard user params:
    output_dir: str
    number_of_pools: int
    model_year: int
    input_crs: int
    output_crs: typing.Any = None
    main_log_file: str
    max_zone_number: int
    node_offset: int
    max_regular_zone: int
    time_periods: list
    add_channelization: bool
    transit_version: int
    # Schema checks after each stage: "off", "warn" (log and continue; lane
    # counts still stop the build) or "error" (any failure stops the build).
    # A table that passes is passed on with its dtypes coerced to the schema.
    schema_validation: typing.Literal["off", "warn", "error"] = "error"

    @field_validator("schema_validation", mode="before")
    @classmethod
    def _yaml_off(cls, value):
        # YAML reads a bare `off` as the boolean False.
        return "off" if value is False else value

    # This implementation's schema file (Python: DataFrameModel classes that
    # replace the package's of the same name), relative to the configs
    # folder; --schema overrides it. Default: the package's schemas. See
    # network_builder/schemas/custom.py.
    schema_file: Optional[str] = None

    # Debugging: hash each stage's required tables before and after it runs
    # and warn when a stage changed one (slow; also --debug-mutation-check).
    debug_mutation_check: bool = False

    # Checkpoints: each stage's tables, saved as parquet so a later run can
    # resume at a stage (network_builder run --start-at <stage>).
    save_checkpoints: bool = True
    checkpoint_dir: Optional[str] = None  # default: <output_dir>/checkpoints

    @model_validator(mode="before")
    @classmethod
    def _no_column_lists(cls, values):
        # Replaced by the edge schemas: a config that still sets them would
        # expect them to have an effect.
        stale = [k for k in (
            "dir_columns", "dir_toll_columns", "non_dir_columns", "intermediate_keep_columns",
            "emme_link_columns", "additional_keep_columns", "emme_node_columns",
        ) if k in values]
        if stale:
            raise ValueError(
                f"{', '.join(stale)} are no longer used: the edge, link and node columns the "
                "build compares, swaps and keeps come from the schemas (the package's, or this "
                "implementation's schema_file; see network_builder/schemas/custom.py). "
                "Remove them from config.yaml."
            )
        return values

    @model_validator(mode="after")
    def _default_checkpoint_dir(self):
        if not self.checkpoint_dir:
            self.checkpoint_dir = str(Path(self.output_dir) / "checkpoints")
        return self

    # Projects:
    update_network_from_projects: bool
    scenario_name: str
    projects_version_year: int
    project_buffer_dist: int

    # Others:
    # Facilities where slope should be calculated; slope of 0 is assumed otherwise
    bike_facility_types: list
    hov_shift_dist: float
    build_transit_headways: bool
    build_bike_network: bool
    save_network_files: bool
    create_emme_network: bool
    export_build_files: bool
    emme_folder_name: str
    emmebank_title: str
    submode_dict: dict

    # Bike Network
    elev_conversion: float  # Convert raster elevation from meters to feet
    raster_file_path: str
    ferry_link_factor: int

    transit_headway_mapper: dict
    reversibles: dict
    extra_attributes: dict
    toll_columns: list
    project_columns: list
    project_update_columns: list
    link_time_facility_types: list
    hot_rate_dict: dict
    hot_tolls: dict
    walk_links: dict
    weave_links: dict
    standard_links: dict
    bat_links: dict
    hov_capacity: str
    hov_lanes: dict
    hov_modes: dict
    reverse_walk_link_facility_types: list
    standard_facility_types: list

    @validator("data_source_type")
    def method_is_valid(cls, method: str) -> str:
        allowed_set = {"enterprise_gdb", "file_gdb", "parquet"}
        if method not in allowed_set:
            raise ValueError(f"must be in {allowed_set}, got '{method}'")
        return method

    @validator("use_sqlalchemy", always=True)
    def enterprise_gdb_required_fields_boolean(cls, v, values, **kwargs):
        if values["data_source_type"] == "enterprise_gdb":
            if type(v) != bool:
                raise ValueError(
                    f"Field must be boolean when using enterprise_gdb as data source!"
                )
            else:
                return v

    @validator("server", "database", "version", always=True)
    def enterprise_gdb_required_fields_string(cls, v, values, **kwargs):
        if values["data_source_type"] == "enterprise_gdb":
            if type(v) != str:
                raise ValueError(
                    f"Field must be boolean when using enterprise_gdb as data source!"
                )
            else:
                return v

    @validator("file_gdb_path", always=True)
    def file_gdb_required_fields_string(cls, v, values, **kwargs):
        if values["data_source_type"] == "file_gdb":
            if type(v) != str:
                raise ValueError(
                    f"Field must be boolean when using enterprise_gdb as data source!"
                )
            else:
                return v


    @validator("parquet_dir", always=True)
    def parquet_required_fields_string(cls, v, values, **kwargs):
        if values.get("data_source_type") == "parquet" and type(v) != str:
            raise ValueError("parquet_dir must be set when data_source_type is parquet")
        return v


class ValidateTableSettings(BaseModel):
    mode_attributes: Optional[str] = None

    mode_tolls: str

    edges: str

    transit_lines: str

    transit_points: str

    turn_movements: str

    junctions: str

    transit_frequencies: str

    project_routes: str

    projects_in_scenarios: str

    project_attributes: Optional[str] = None

    point_events: str

    zones: str

    @validator("mode_attributes")
    def prevent_none(cls, v):
        assert v is not None, "size may not be None"
        return v
