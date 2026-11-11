# Аналитический слой интернет-магазина

Витрины интернет-магазина в Greenplum, собранные dbt по схеме «звезда».

Данные идут из OLTP-базы PostgreSQL (база `shop`) через сервис loader в Greenplum (база `dwh`, схема `raw`). dbt читает `raw` и строит слои `staging`, `intermediate` и `marts`.

## Слои

| Слой | Схема | Материализация | Модели |
| --- | --- | --- | --- |
| staging | `analytics_staging` | view | `stg_shop__customers`, `stg_shop__orders`, `stg_shop__order_items`, `stg_shop__payments`, `stg_shop__products`, `stg_shop__product_categories` |
| intermediate | `analytics_intermediate` | view | `int_orders_with_payments`, `int_product_categories` |
| marts | `analytics_marts` | table, `fct_order_items` инкрементальная | `fct_orders`, `fct_order_items`, `dim_customers`, `dim_products`, `dim_dates` |

## Модель данных

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : "customer_id"
    dim_customers ||--o{ fct_order_items : "customer_id"
    dim_products ||--o{ fct_order_items : "product_id"
    dim_dates ||--o{ fct_orders : "order_date"
    dim_dates ||--o{ fct_order_items : "order_date"
    fct_orders ||--|{ fct_order_items : "order_id"
```

| Витрина | Одна строка | Бизнес-вопрос |
| --- | --- | --- |
| `fct_orders` | заказ без тестовых | Число и сумма заказов, подтверждена ли покупка, сколько разных товаров в заказе |
| `fct_order_items` | товар в заказе | Выручка и возвраты по товару, клиенту и дню, состав чека |
| `dim_customers` | клиент, в том числе без покупок | Доля покупателей по каналам привлечения, первая покупка, выручка клиента, город |
| `dim_products` | товар | Бренд и иерархия категорий, какие ветки каталога дают выручку |
| `dim_dates` | день | Выручка по месяцам, кварталам и выходным |

**Подтверждённая покупка** определена в doc-блоке `confirmed_order`: статус `paid` и хотя бы одна успешная оплата. Возврат оплатой не считается. Тестовые заказы в витрины не попадают.

Дерево категорий разворачивает рекурсивный CTE в `int_product_categories`. Сейчас глубина равна 3 (`Home > Kitchen > Cookware`). Четвёртый уровень не требует правок: корень передаётся вниз по рекурсии, а родитель остаётся непосредственным предком.

## Хранение в Greenplum

Факты соединяются с сырыми строками заказа по `order_id`. Если `fct_order_items` распределить по `order_item_id`, а `fct_orders` по `order_id`, при соединении одна из таблиц будет переслана между сегментами. Поэтому оба факта распределены по `order_id`: строки одного заказа лежат на одном сегменте.

| Витрина | Хранение | Почему |
| --- | --- | --- |
| `fct_orders` | `distributed by (order_id)`, колоночная AO | Крупный факт. `order_id` равномерно распределяется и служит ключом соединений с позициями и платежами. Отчёты читают несколько мер, а не всю строку |
| `fct_order_items` | `distributed by (order_id)`, колоночная AO | Тот же ключ, что у `fct_orders`, поэтому сумма чека и позиции сходятся без пересылки. Колоночное хранение подходит для мер `quantity`, `line_amount`, `discount_amount` |
| `dim_customers` | `distributed replicated` | 40 строк. Копия на каждом сегменте, соединение с фактом без движения данных |
| `dim_products` | `distributed replicated` | 13 строк, тот же приём |
| `dim_dates` | `distributed replicated` | Календарь на 133 дня, его дешевле размножить, чем пересылать |



## Инкрементальная модель `fct_order_items`

Модель: `materialized='incremental'`, `unique_key='order_item_id'`, стратегия `delete+insert`.

- Первый запуск (и `--full-refresh`) загружает позиции всех нетестовых заказов.
- Следующие запуски берут только строки с `ordered_at` больше максимума, который уже есть в витрине.

Такой фильтр пропускает изменения в уже загруженных заказах:

- новую позицию в старом заказе, если время заказа не изменилось;
- изменение цены, скидки или количества у уже загруженной позиции;
- удаление позиции в источнике;
- смену `is_confirmed` и `order_status`, когда поздний платёж или возврат приходит к старому заказу.


## Тесты

Generic-тесты: `unique` и `not_null` на ключах staging и marts, `relationships` от фактов к измерениям, `accepted_values` на статусы заказа и платежа, собственный тест `non_negative`.

Singular-тесты на бизнес-логику:

1. Сумма заказа в `fct_orders` равна сумме `line_amount` его позиций.
2. Сумма подтверждённых покупок в витрине равна сумме, посчитанной по `source('shop', 'orders')` и `source('shop', 'payments')`.
3. У возвращённого заказа `net_paid_amount = 0`.
4. Подтверждённому заказу не списали больше его суммы. Уровень `severity: warn`.

Дополнительно: первая подтверждённая покупка не раньше регистрации клиента.

### Известная ошибка в данных

Тест `assert_confirmed_paid_not_above_order_amount` (уровень `warn`) находит заказ 113: сумма заказа 200,00, успешных оплат две на 200 каждая, всего 400,00. Это двойное списание в источнике. Данные не исправлялись, а тест оставлен предупреждением. Выручка считается по `order_amount`, поэтому лишние 200,00 в неё не попадают.



## Граф зависимостей (lineage)

![Lineage](docs/lineage.png)