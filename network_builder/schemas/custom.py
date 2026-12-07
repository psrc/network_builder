"""An implementation's own schemas: a Python file of DataFrameModel classes.

The file is named by config.schema_file (relative to the configs folder)
or by `network_builder run --schema PATH`, which wins. Every class it
defines whose name is one of the package's schema classes (Edges,
ScenarioEdges, Junctions, ModelLinks, TransitLines, ...) is used for the
build in place of the package's class; the others keep the package's.
Stages keep declaring the package classes: the pipeline validates and
trims with for_config(model, config), and the steps that read column
metadata use schemas_for(config).

Inheritance chains (each stage's schema adds the columns that stage adds):

    Edges -> ScenarioEdges -> ThinnedEdges -> HOVFlaggedEdges -> HOVEdges
    Edges -> TransRefEdges
    Junctions -> ThinnedJunctions -> HOVJunctions;  Junctions -> InputJunctions
    ModelLinks -> WeightedLinks -> FinalLinks
    TurnMovements -> ModelTurns

When a file replaces a class, every class after it in its chain must be
declared again in the file so that it inherits the new one, e.g.

    import network_builder.schemas as base

    class Edges(base.Edges):
        Processing_x: Series[int] = Field(metadata={"thin_compare": True})

    class ScenarioEdges(Edges, base.ScenarioEdges):
        pass
    ... (ThinnedEdges, HOVFlaggedEdges, HOVEdges, TransRefEdges)

Checks when the file is loaded (SchemaFileError):
  - a public DataFrameModel class with a name that is not a schema name
    (name helper classes with a leading underscore);
  - a class that does not subclass the one before it in its chain;
  - an IJ/JI directional column without its partner;
  - a time period of the config without its lane and toll edge columns.
"""

from __future__ import annotations

import hashlib
import importlib.util
import sys
from functools import lru_cache
from pathlib import Path

CHAINS = (
    ("Edges", "ScenarioEdges", "ThinnedEdges", "HOVFlaggedEdges", "HOVEdges"),
    ("Edges", "TransRefEdges"),
    ("Junctions", "ThinnedJunctions", "HOVJunctions"),
    ("Junctions", "InputJunctions"),
    ("ModelLinks", "WeightedLinks", "FinalLinks"),
    ("TurnMovements", "ModelTurns"),
)
# Per period and direction, the edge columns the build reads.
PERIOD_COLUMNS = (
    "LanesGP", "LanesHOV",
    "tollSOV", "tollHOV2", "tollHOV3", "tollTrkLt", "tollTrkMed", "tollTrkHvy",
)


class SchemaFileError(ValueError):
    """A schema file cannot be loaded or does not fit the build."""


@lru_cache(maxsize=None)
def _package_schemas():
    """The package's schema classes by name (do not change the dict)."""
    import network_builder.schemas as base
    from pandera.pandas import DataFrameModel

    return {
        name: getattr(base, name)
        for name in base.__all__
        if isinstance(getattr(base, name), type) and issubclass(getattr(base, name), DataFrameModel)
    }


def schema_names():
    """The package's schema classes by name (a copy)."""
    return dict(_package_schemas())


class Schemas:
    """The schema classes of one build: the package's, with those of a
    schema file in their place. schemas.Edges, schemas.get("Edges")."""

    def __init__(self, classes, path=None):
        self._classes = dict(classes)
        self.path = path

    def get(self, name):
        return self._classes.get(name)

    def __getattr__(self, name):
        classes = self.__dict__.get("_classes", {})
        if name in classes:
            return classes[name]
        raise AttributeError(name)

    @property
    def replaced(self):
        """Names of the classes the schema file replaced."""
        defaults = _package_schemas()
        return sorted(n for n, cls in self._classes.items() if cls is not defaults.get(n))


def _load_module(path):
    path = Path(path)
    if not path.is_file():
        raise SchemaFileError(f"Schema file not found: {path}")
    name = "network_builder_schema_" + hashlib.sha1(str(path.resolve()).encode()).hexdigest()[:12]
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # pandera resolves annotations through it
    try:
        spec.loader.exec_module(module)
    except Exception as exc:
        del sys.modules[name]
        raise SchemaFileError(f"Cannot load schema file {path}: {type(exc).__name__}: {exc}") from exc
    return module


def _check(schemas, source):
    from network_builder.schemas.validate import directional_pairs

    for chain in CHAINS:
        for parent, child in zip(chain, chain[1:]):
            if not issubclass(schemas.get(child), schemas.get(parent)):
                raise SchemaFileError(
                    f"{source}: {child} must subclass the file's {parent}: a file that "
                    f"replaces {parent} declares {child} again, e.g. "
                    f"class {child}({parent}, base.{child}): pass"
                )
    for name, cls in schemas._classes.items():
        try:
            directional_pairs(cls)
        except ValueError as exc:
            raise SchemaFileError(f"{source}: {exc}") from exc


def load_schemas(path=None) -> Schemas:
    """The package's schemas with those of the file at path in their place
    (the package's alone for None). Checked; see the module docstring."""
    from pandera.pandas import DataFrameModel

    classes = schema_names()
    if path is None:
        return Schemas(classes)
    module = _load_module(path)
    unknown = []
    for attr, value in vars(module).items():
        if not (isinstance(value, type) and issubclass(value, DataFrameModel)):
            continue
        if value.__module__ != module.__name__ or attr.startswith("_"):
            continue  # imported, or a helper
        if attr in classes:
            classes[attr] = value
        else:
            unknown.append(attr)
    if unknown:
        raise SchemaFileError(
            f"{path}: {', '.join(sorted(unknown))} is not a schema name; the names are "
            f"{', '.join(sorted(classes))} (name helper classes with a leading underscore)"
        )
    schemas = Schemas(classes, str(path))
    _check(schemas, path)
    return schemas


def check_time_periods(schemas, time_periods):
    """Raise SchemaFileError when Edges lacks a period's lane or toll columns."""
    columns = set(schemas.Edges.to_schema().columns)
    missing = [
        f"{direction}{part}{period}"
        for period in time_periods
        for part in PERIOD_COLUMNS
        for direction in ("IJ", "JI")
        if f"{direction}{part}{period}" not in columns
    ]
    if missing:
        source = schemas.path or "the package's edge schema"
        shown = ", ".join(missing[:6]) + (", ..." if len(missing) > 6 else "")
        raise SchemaFileError(
            f"{source}: Edges has no columns for time period(s) "
            f"{sorted({m[-2:] for m in missing})} of the config: {shown}"
        )


_cache = {}


def schemas_for(config) -> Schemas:
    """The schemas of config (its schema_file, checked against its
    time_periods). Loaded once per file and periods."""
    path = getattr(config, "schema_file", None) if config is not None else None
    periods = tuple(getattr(config, "time_periods", None) or ())
    stamp = Path(path).stat().st_mtime_ns if path and Path(path).is_file() else None
    key = (str(path) if path else None, stamp, periods)
    if key not in _cache:
        schemas = load_schemas(path)
        check_time_periods(schemas, periods)
        _cache[key] = schemas
    return _cache[key]


def for_config(model, config):
    """config's class for model when model is one of the package's schema
    classes; model itself otherwise (or when config is None)."""
    if model is None or config is None:
        return model
    name = getattr(model, "__name__", None)
    if _package_schemas().get(name) is not model:
        return model
    return schemas_for(config).get(name)
