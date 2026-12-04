import logging
import shutil
from pathlib import Path

WIPE_MODES = ("full", "resume")


class FileSystem:
    """The build's output folders.

    wipe_mode
      "full"    remove the whole output_dir and create it again (a new build).
      "resume"  remove everything under output_dir except the checkpoint dir
                (config.checkpoint_dir), so a resumed build (--start-at) can
                load the checkpoints; the Emme folder is always removed.

    The logger is usually set after the folders exist (the log file is in
    log_dir): messages before that are kept and written by set_logger().
    """

    def __init__(self, config, configs_dir, wipe_mode="full", logger=None):
        if wipe_mode not in WIPE_MODES:
            raise ValueError(f"wipe_mode must be one of {WIPE_MODES}, not {wipe_mode!r}")
        self.config = config
        self.configs_dir = Path(configs_dir)
        self.wipe_mode = wipe_mode
        self.logger = logger
        self._pending = []

        self.output_dir = Path(config.output_dir)
        checkpoint_dir = getattr(config, "checkpoint_dir", None)
        self.checkpoint_dir = Path(checkpoint_dir) if checkpoint_dir else self.output_dir / "checkpoints"
        if wipe_mode == "full":
            self.create_directory(path=self.output_dir)
        else:
            self._clear_except(self.output_dir, self.checkpoint_dir)

        self.emme_dir = self._make(self.output_dir / config.emme_folder_name, wipe=True)
        self.log_dir = self._make(self.output_dir / "logs")
        self.shapefile_dir = self._make(self.output_dir / "shapefiles")
        self.build_file_dir = self._make(self.output_dir / "build_files")

        self.roadway_dir = self._make(self.build_file_dir / "roadway")
        self.transit_dir = self._make(self.build_file_dir / "transit")
        self.turns_dir = self._make(self.build_file_dir / "turns")
        self.shape_dir = self._make(self.build_file_dir / "shape")
        self.extra_attributes_dir = self._make(self.build_file_dir / "extra_attributes")

    # ------------------------------------------------------------------ #
    def set_logger(self, logger):
        """Use logger from now on, and write the messages logged before it."""
        self.logger = logger
        for message in self._pending:
            logger.info(message)
        self._pending = []

    def _log(self, message):
        if self.logger is None:
            self._pending.append(message)
        else:
            self.logger.info(message)

    def _make(self, path, wipe=False):
        """Create path (empty it first if wipe)."""
        path = Path(path)
        if wipe and path.exists():
            shutil.rmtree(path)
            self._log(f"Directory {path} removed.")
        path.mkdir(parents=True, exist_ok=True)
        return path

    def _clear_except(self, folder, keep):
        """Remove everything in folder except keep (and the folders above it)."""
        folder, keep = Path(folder), Path(keep).resolve()
        folder.mkdir(parents=True, exist_ok=True)
        for child in folder.iterdir():
            resolved = child.resolve()
            if resolved == keep:
                self._log(f"Keeping checkpoints in {child}.")
            elif keep.is_relative_to(resolved) and child.is_dir():
                self._clear_except(child, keep)
            elif child.is_dir():
                shutil.rmtree(child)
            else:
                child.unlink()
        self._log(f"Directory {folder} emptied except {keep}.")

    def create_directory(self, path_parts: list = None, path: str = None) -> Path:
        """Create a directory, removing it first if it exists."""
        if path_parts:
            path = Path(*path_parts)
        path = Path(path)
        if path.exists():
            shutil.rmtree(path)
            path.mkdir(parents=True)
            self._log(f"Directory {path} already existed: removed and created again.")
        else:
            path.mkdir(parents=True)
            self._log(f"Directory {path} created.")
        return path
