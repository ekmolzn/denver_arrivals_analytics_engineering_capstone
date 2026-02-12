with 
    dates as(
        select distinct
            flight_date as date_key,
            extract(year from flight_date) as year,
            extract(month from flight_date) as month,
            extract(dayofweek from flight_date) as day_of_week
        from {{ ref('stg_arrivals') }}
    ),

    holidays as(
        select 
            holiday_date,
            holiday_period
        from {{ ref('holiday_dates') }}
    )

select
    d.*,
    case when h.holiday_date is not null then 1 else 0 end as is_holiday,
    h.holiday_period
from dates d
left join holidays h 
    on d.date_key = h.holiday_date