with
    info as(
        select distinct
            {{ dbt_utils.generate_surrogate_key([
                'carrier_code', 
                'flight_number', 
                'origin_airport', 
                "coalesce(tail_number, 'UNKNOWN')"
            ]) }} as flight_info_key,
            carrier_code,
            flight_number,
            coalesce(tail_number, 'UNKNOWN') as tail_number,  -- ← Replace NULLs
            origin_airport
        from {{ ref('stg_arrivals') }}
    ),

    carriers as(
        select
            carrier_code,
            carrier_name
        from {{ ref('carrier_names') }}
    )

select
    i.flight_info_key,
    i.carrier_code,
    c.carrier_name,
    i.flight_number,
    i.tail_number,
    i.origin_airport
from info i
left join carriers c on c.carrier_code = i.carrier_code