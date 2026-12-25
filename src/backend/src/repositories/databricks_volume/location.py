"""Where a Unity Catalog volume, and a file or directory inside it, lives."""

from dataclasses import dataclass


@dataclass(frozen=True)
class VolumeLocation:
    """One volume, named by its catalog, schema and volume name."""

    catalog: str
    schema: str
    volume_name: str

    @property
    def full_name(self) -> str:
        """The three-part name the catalog API takes (``catalog.schema.volume``)."""
        return f"{self.catalog}.{self.schema}.{self.volume_name}"

    @property
    def base_path(self) -> str:
        """The volume's root in the Files API (``/Volumes/catalog/schema/volume``)."""
        return f"/Volumes/{self.catalog}/{self.schema}/{self.volume_name}"

    def file_path(self, file_name: str) -> str:
        """A file directly under the volume root."""
        return f"{self.base_path}/{file_name}"

    def subpath(self, relative: str) -> str:
        """A directory under the root; an empty ``relative`` is the root itself."""
        return f"{self.base_path}/{relative}" if relative else self.base_path
