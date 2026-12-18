The ``upscaler`` blueprint takes ``uscl_file_locations``, a list of output directories read in order, so one upscaler step joins the output of a child run split into chunks (schema 1.2.0).
- Give either ``uscl_file_locations`` or ``uscl_file_location``, not both; an empty directory, or a gap or overlap in time between directories, is refused.
