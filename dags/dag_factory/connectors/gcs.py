"""GCS files, as a source or as a sink."""
from ._files import endpoints

SOURCE, SINK = endpoints("gcs", "Google Cloud Storage", "Google Cloud connection (default google_cloud_default)")
