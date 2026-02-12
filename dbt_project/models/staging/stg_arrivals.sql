select
    row_number() over (order by carrier_code, flight_date, scheduled_arrival_time) as arrival_id,
    
    carrier_code,
    flight_date,
    flight_number,
    tail_number,
    origin_airport,
    scheduled_arrival_time,
    scheduled_elapsed_minutes,
    tgt_arrival_delay_minutes
    
from {{ source('nzlomke70593', 'raw_arrivals') }}
where flight_date is not null