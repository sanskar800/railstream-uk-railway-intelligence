-- gold.locations: every STANOX with its name and, where NaPTAN has the station, coordinates
-- (task 12a.3). The map and the API join gold tables to this. CORPUS has no coordinates;
-- NaPTAN covers passenger stations, not junctions, yards or depots, so those have
-- has_coordinates = false and are listed but not mapped.
-- Rebuilt whole each time (11 k rows): not part of the rolling window.
{{ config(rebuild_window_column=none) }}

with corpus as (
    select stanox, location_name, crs, tiploc
    from {{ source('ref', 'locations') }}
    where stanox is not null
    qualify row_number() over (partition by stanox order by loaded_at desc, tiploc) = 1
),

stations as (  -- one row per STANOX, matched through all of its TIPLOCs (F39)
    select stanox, station_name, latitude, longitude
    from {{ ref('naptan_rail_stations') }}
)

select
    c.stanox,
    c.location_name,
    c.crs,
    c.tiploc,
    s.station_name,
    s.latitude,
    s.longitude,
    s.latitude is not null as has_coordinates
from corpus as c
left join stations as s on s.stanox = c.stanox
