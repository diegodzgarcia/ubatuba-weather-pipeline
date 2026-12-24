-- models/marts/dim_date.sql

with date_spine as (

    -- gera um array de datas de 1950-01-01 até hoje, um dia por posição
    -- UNNEST "explode" o array em uma linha por data
    select
        date_day
    from unnest(
        generate_date_array('1950-01-01', current_date(), interval 1 day)
    ) as date_day

)

select
    date_day,
    extract(year from date_day) as year,
    extract(month from date_day) as month,
    extract(day from date_day) as day,

    -- estação do ano, hemisfério sul (dez/jan/fev = verão)
    case
        when extract(month from date_day) in (12, 1, 2) then 'Verao'
        when extract(month from date_day) in (3, 4, 5) then 'Outono'
        when extract(month from date_day) in (6, 7, 8) then 'Inverno'
        when extract(month from date_day) in (9, 10, 11) then 'Primavera'
    end as season,

    -- string "2024-01" pra facilitar join com ENSO e agrupamentos por mês
    format_date('%Y-%m', date_day) as year_month

from date_spine