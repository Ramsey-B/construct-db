WITH items AS (SELECT record_id,from_utf8(raw_bytes) doc FROM lake.generic.c_7eb86904a91f9f7cd5a02636e90892af4793bbc8770a1ff6284e7260 FOR VERSION AS OF 4997057151862916043 WHERE tenant_id='growth_small_visibility_20261115' AND collection_id='items' AND NOT deleted),
owners AS (SELECT record_id,from_utf8(raw_bytes) doc FROM lake.generic.c_954d3f9c364b46ddc5e092ae4a47da38f4db92a3e6a77986fa77de4b FOR VERSION AS OF 5417832394580118424 WHERE tenant_id='growth_small_visibility_20261115' AND collection_id='owners' AND NOT deleted),
groups AS (SELECT record_id,from_utf8(raw_bytes) doc FROM lake.generic.c_835a6505ca2feecc8580055c837aec24855675582a95a67e18bcd315 FOR VERSION AS OF 6433875382046576099 WHERE tenant_id='growth_small_visibility_20261115' AND collection_id='groups' AND NOT deleted)
SELECT count(DISTINCT i.record_id) matching_records,
 count(DISTINCT CASE WHEN json_extract_scalar(i.doc,'$.label')='bucket0' THEN i.record_id END) selected_records
FROM items i CROSS JOIN UNNEST(CAST(json_extract(i.doc,'$.links') AS ARRAY(JSON))) AS link(value)
JOIN owners o ON json_extract_scalar(link.value,'$.principal')=json_extract_scalar(o.doc,'$.id')
 AND json_extract_scalar(link.value,'$.realm')=json_extract_scalar(o.doc,'$.realm')
JOIN groups g ON json_extract_scalar(o.doc,'$.team')=json_extract_scalar(g.doc,'$.code')
WHERE json_extract_scalar(link.value,'$.enabled')='true' AND json_extract_scalar(g.doc,'$.active')='true'
