select
    weather_timestamp,
    temperature_celsius,
    precipitation_mm,
    wind_speed_kmh,
    snowfall_cm
from {{ source('nzlomke70593', 'raw_weather') }}
where weather_timestamp is not null