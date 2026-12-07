-- Fails if any message is empty once trimmed.
select source_file
from {{ ref('analytics_messages') }}
where trim(message) = ''
