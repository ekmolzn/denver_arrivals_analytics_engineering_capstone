select
    s.arrival_id,
    f.flight_info_key,  -- FK to dim_flight_info
    s.flight_date as date_key,  -- FK to dim_date
    s.scheduled_arrival_time,

    -- Join weather on truncated hour from scheduled_arrival_time
    w.temperature_celsius,
    w.precipitation_mm,
    w.wind_speed_kmh,
    w.snowfall_cm,

    s.scheduled_elapsed_minutes,
    s.tgt_arrival_delay_minutes,
    case when s.tgt_arrival_delay_minutes >= 15 then 1 else 0 end as is_late --standard airline late >15 minute flag

from {{ ref('stg_arrivals') }} s
left join {{ ref('dim_flight_info') }} f 
    on f.carrier_code = s.carrier_code
    and f.flight_number = s.flight_number
    and f.origin_airport = s.origin_airport
    and f.tail_number = coalesce(s.tail_number, 'UNKNOWN')
left join {{ ref('stg_weather') }} w 
    on date_trunc('hour', cast(concat(s.flight_date, ' ', s.scheduled_arrival_time) as timestamp)) = date_trunc('hour', w.weather_timestamp)