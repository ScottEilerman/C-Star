The ``upscaler`` blueprint takes ``uscl_file_locations``, a list of output directories whose files are combined in time order, so one upscaler step can upscale a child run split into chunks (schema 1.2.0).
- Give either ``uscl_file_locations`` or ``uscl_file_location``, not both; a directory listed twice, an empty directory, or a gap or overlap in time between directories is refused.
