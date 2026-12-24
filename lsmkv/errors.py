class CorruptionError(Exception):
    """A checksum didn't match: the file on disk isn't what was written."""
