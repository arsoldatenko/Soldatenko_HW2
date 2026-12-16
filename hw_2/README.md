# ДЗ 2. Загрузка товаров в PostgreSQL

Как и в 1 дз, беру товары из [DummyJSON](https://dummyjson.com/products)

Схема движения данных

```text
DummyJSON → stg.products → очистка данных → ods.products
```

Оба слоя находятся в одной базе Postgres в разных схемах.

## исходные данные

В `stg.products` сохраняю товары до очистки

| Поле | Тип | Что хранится |
| --- | --- | --- |
| row_num | INTEGER | Номер строки по порядку, PK |
| data | JSONB | Данные одного товара из API |

В `data` лежат числа `id` `price` `stock` и строки `title`, `category`.

После получения всех страниц заменяю содержимое таблицы целиком. В STG остаётся только последняя загрузка.

## очищенные данные

В `ods.products` одна строка соответствует одному товару. Здесь храню его актуальные данные.

| Поле | Тип | Что хранится |
| --- | --- | --- |
| id | INTEGER | Номер товара из API PK |
| product_name | TEXT | Название из поля title |
| category | TEXT | Категория |
| price | NUMERIC(10, 2) | Цена |
| stock | INTEGER | Остаток в штуках |

Убираю пробелы по краям названия и категории, а цену округляю до двух знаков. Поля обязательны, строки с пустым названием или категорией и строки с отрицательным остатком пропускаем. В случае если `id` повторяется, то берем первую подходящую строку по `row_num`.

Сравниваю товары по `id`. Новые добавляю, а у существующих обновляем только изменившиеся данные. Когда товара больше нет в полном ответе API, то удаляем товар из ODS.

## Инкрементальная загрузка
В STG каждый раз загружаю весь список делаю инкремент в OD и сравниваю по `id` название, категорию, цену и остаток. Если всё совпадает, то строку не трогаю

Прогресс хранится в самой `ods.products` - это данные после последней успешной загрузки. Все изменения в ODS идут в одной транзакции соотв. при ошибке они откатятся.

Если товар с меньшим номером пришёл позже, он всё равно попадёт в ODS

## Проверка загрузки

По умолчанию в DAG `products_etl` параметр `batch` равен `api`, товары берутся с сайта. Для проверки на пустой базе использовал [batch1.json](sample_data/batch1.json) и [batch2.json](sample_data/batch2.json).

| batch | Добавлено | Обновлено | Удалено | Строк в ODS | Разных id |
| --- | --- | --- | --- | --- | --- |
| batch1 | 3 | 0 | 0 | 3 | 3 |
| batch2 | 1 | 1 | 1 | 3 | 3 |
| batch2 повторно | 0 | 0 | 0 | 3 | 3 |

У товара 1 цена поменялась с 9.99 на 11.99, товар 2 добавился, 3 остался прежним, 4 удалился. При повторе ничего не изменилось.

В [результатах запуска](evidence/load.txt) вывел `xmin`номер транзакции, которая записала строку. У товара 3 он одинаковый на всех запусках .

## инструкция запуска

Нужен Docker Desktop с Docker Compose. Использую Airflow 3.3.1 и Postgres 15. Библиотеки для DAG уже есть в образе Airflow.

Команды для PowerShell из корня репозитория. При первом запуске создаём `.env` и меняем `change_me` на свой пароль для базы.

```powershell
Set-Location hw_2
Copy-Item .env.example .env
notepad .env
```

Дальше все команды выполнять из папки `hw_2`.

```powershell
docker compose up -d
docker compose exec -T airflow airflow dags list
```

Когда в списке появится `products_etl`, включаем его и запускаем загрузку из DummyJSON.

```powershell
docker compose exec -T airflow airflow dags unpause products_etl
docker compose exec -T airflow airflow dags trigger products_etl
docker compose exec -T airflow airflow dags list-runs products_etl
```

Дожидаемся статуса `success`. Чтобы проверить статус ещё раз, повторяем последнюю команду.

[Airflow](http://127.0.0.1:8080) открывается в браузере. Логин `admin`, пароль можно посмотреть командой

```powershell
docker compose exec -T airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Чтобы получить те же числа, что в таблице выше, на пустой базе до загрузки из API DAG через Trigger три раза. В поле `batch` по очереди указываю `batch1`, `batch2`, `batch2`. Каждый файл считается полным списком товаров, поэтому отсутствующие в нём товары удалятся из ODS.

![Граф задач Airflow](evidence/dag.svg)

## Проверка таблиц

```powershell
docker compose exec -T db psql -U student -d shop -c "SELECT * FROM stg.products ORDER BY row_num LIMIT 2;"
docker compose exec -T db psql -U student -d shop -c "SELECT * FROM ods.products ORDER BY id LIMIT 2;"
docker compose exec -T db psql -U student -d shop -c "SELECT count(*), count(distinct id) FROM ods.products;"
```

## Проверка качества данных

Для проверки взял `batch2.json` запустил как есть, далее во втором товаре убрал id. Для третьего запуска вернул id и поменял цену на -1. Во втором и третьем запусках загрузка остановилась на второй строке. В обеих таблицах осталось по 3 товара от первого запуска.

[Результаты трёх запусков](evidence/quality.txt)
