select
    source_file,
    source,
    message,
    length(message) as message_length,
    loaded_at
from {{ source('staging', 'stg_blob_files') }}
