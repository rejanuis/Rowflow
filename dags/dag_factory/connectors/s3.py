"""S3 files, as a source or as a sink."""
from ._files import endpoints

SOURCE, SINK = endpoints("s3", "Amazon S3", "AWS connection (default aws_default)")
