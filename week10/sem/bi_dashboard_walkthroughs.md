# Один борд в пяти BI-системах: сценарии семинара 10

Последовательность: **Grafana → Superset → Metabase → Redash → DataLens**.

В каждой системе строим «Продажи интернет-магазина» из трёх панелей:

| Панель | Визуализация | Вопрос |
| --- | --- | --- |
| GMV за период | Крупное число | Сколько продали? |
| GMV по дням | Линия | Как менялись продажи? |
| Топ-5 категорий по GMV | Столбцы | Какие категории лидируют? |

**На каждую систему — около 6:30, ещё 30 секунд в запасе.** Это план демонстрации с копированием готового SQL и короткими репликами, а не измеренный результат прогона. Установка, первый вход, подключение PostgreSQL и подготовка датасетов выполняются **заранее**. Все пять демонстраций займут около 35 минут.

Инструкции составлены по схеме `week10/sem/demo_db/migrations/V001__business.sql` и официальной документации. Полный проход по запущенным интерфейсам не выполнялся. Названия элементов могут отличаться: в материалах Superset 3.0.0, у Metabase и Grafana версии не закреплены; DataLens Open Source может отличаться от облачной документации.

## 0. Общая подготовка до семинара

### 0.1. Запустить сервисы и проверить подключение

| Система | Адрес в стенде | Источник данных |
| --- | --- | --- |
| Grafana | http://localhost:3000 | PostgreSQL data source |
| Superset | Обычно http://localhost:8088 | Database + Dataset |
| Metabase | http://localhost:12345 | Database |
| Redash | http://localhost:5001 | PostgreSQL Data Source |
| DataLens | http://localhost:8081 | PostgreSQL connection + Dataset |

Redash и DataLens: команды запуска в [demo_redash/README.md](demo_redash/README.md) и [demo_datalens/README.md](demo_datalens/README.md). Память Docker ограничена: сервисы можно демонстрировать по очереди, запуская каждый заранее.

Параметры **учебной**, а не внутренней служебной PostgreSQL:

| Поле | Значение |
| --- | --- |
| Host из контейнера | `host.docker.internal` |
| Port | `5432` |
| Database | `postgres` |
| User / Password | `postgres` / `postgres` |
| SSL | Выключен для локального стенда |
| Schema | `business` |

Если BI работает непосредственно на компьютере, вместо `host.docker.internal` используйте `localhost`. Для облачного DataLens этот адрес не подходит: данный сценарий рассчитан на локальный DataLens Open Source.

### 0.2. Проверить даты и создать представление

Выполнить один раз в SQL-клиенте PostgreSQL:

```sql
SELECT min(purchase_date), max(purchase_date), count(*)
FROM business.purchases;

CREATE OR REPLACE VIEW business.sales_dashboard AS
SELECT
    p.purchase_date,
    c.category_name,
    pi.product_count * pi.product_price AS gmv,
    (p.purchase_date AT TIME ZONE 'Europe/Moscow')::date AS purchase_day
FROM business.purchase_items pi
JOIN business.purchases p USING (purchase_id)
JOIN business.products pr USING (product_id)
JOIN business.categories c USING (category_id);
```

Одна строка представления — одна позиция покупки. `gmv` — стоимость позиции, а итоговая метрика — **SUM(gmv)**. `purchase_day` фиксирует календарный день по Москве, чтобы результат не зависел от часового пояса BI-инструмента. Представление не материализовано: запросы читают исходные таблицы.

Если представление с таким именем уже создано по предыдущей инструкции (три поля), эта команда добавляет `purchase_day` в конец. После изменения обновите список колонок в датасетах или синхронизируйте схему Metabase.

В исходных CSV семинара покупки относятся к **21.10.2022–21.10.2023**. Если данные перегенерированы, используйте фактические границы из запроса выше.

Для всех демо:

- Полный период: **01.10.2022–31.10.2023 включительно**.
- Период для демонстрации фильтра: **01.09.2023–30.09.2023 включительно**.
- В интерфейсах с правой границей «до, не включая» вводим соответственно **01.11.2023** и **01.10.2023**.
- Во всех системах показываем число с 0 знаков после запятой; исходная сумма сохраняет копейки.
- Дни без продаж запросы не дополняют нулями.

Контрольная сумма за сентябрь:

```sql
SELECT SUM(gmv) AS september_gmv
FROM business.sales_dashboard
WHERE purchase_day >= DATE '2023-09-01'
  AND purchase_day < DATE '2023-10-01';
```

### 0.3. Общая реплика для начала

> «Построим один и тот же бизнес-борд в разных инструментах: общий оборот, динамика по дням и лидирующие категории. GMV считаем как количество товаров, умноженное на цену из строки покупки».

## 1. Grafana — 6:30

### До демонстрации

1. Открыть Grafana и пройти первый вход.
2. **Connections → Data sources → Add data source → PostgreSQL**.
3. Name: `Shop PostgreSQL`; остальные параметры — из общей таблицы. Host URL: `host.docker.internal:5432`.
4. **Save & test**.

Для этого сценария оставлены запросы к исходным таблицам, как в подготовленном [JSON борда](demo_prometeus_grafana_pg/shop_sales_dashboard.json). Если JSON уже импортирован, для показа с нуля создайте другой борд.

### 1.1. Новый борд — 0:00–0:40

1. **Dashboards → New → New dashboard**.
2. В настройках времени выберите часовой пояс `Europe/Moscow`.
3. Установите абсолютный период: **2022-10-01 00:00 → 2023-11-01 00:00**.
4. **Add visualization → Shop PostgreSQL**.

Реплика:

> «Grafana отправляет SQL в PostgreSQL, а выбранный диапазон дат подставляет в запрос».

### 1.2. GMV за период — 0:40–1:50

В редакторе включите **Code**, Format: **Table**, вставьте SQL:

```sql
SELECT COALESCE(SUM(pi.product_count * pi.product_price), 0) AS gmv
FROM business.purchase_items pi
JOIN business.purchases p USING (purchase_id)
WHERE $__timeFilter(p.purchase_date);
```

1. **Run query**.
2. Visualization: **Stat**.
3. Title: `GMV за период`.
4. Standard options: Unit **Short**, Decimals **0**.
5. **Back to dashboard / Apply**.

Реплика:

> «Запрос возвращает одно число. Макрос timeFilter связывает его с общим фильтром времени».

### 1.3. GMV по дням — 1:50–3:30

**Add → Visualization → Shop PostgreSQL**, Code:

```sql
SELECT
    (date_trunc('day', p.purchase_date AT TIME ZONE 'Europe/Moscow')
        AT TIME ZONE 'Europe/Moscow') AS "time",
    SUM(pi.product_count * pi.product_price) AS gmv
FROM business.purchase_items pi
JOIN business.purchases p USING (purchase_id)
WHERE $__timeFilter(p.purchase_date)
GROUP BY 1
ORDER BY 1;
```

1. Format: **Time series**.
2. Visualization: **Time series**.
3. Title: `GMV по дням`; Unit **Short**, Decimals **0**.
4. **Run query → Back to dashboard / Apply**.

В отличие от короткого варианта в JSON, здесь явно зафиксирован день по Москве; иначе `date_trunc` использует часовой пояс сессии PostgreSQL.

Реплика:

> «Формула та же, но теперь сумма считается за каждый день. Для линии нужны колонка time и сортировка по времени».

### 1.4. Топ-5 категорий — 3:30–5:20

Создайте третью панель, Code:

```sql
SELECT c.category_name AS category,
       SUM(pi.product_count * pi.product_price) AS gmv
FROM business.purchase_items pi
JOIN business.purchases p USING (purchase_id)
JOIN business.products pr USING (product_id)
JOIN business.categories c USING (category_id)
WHERE $__timeFilter(p.purchase_date)
GROUP BY c.category_id, c.category_name
ORDER BY gmv DESC
LIMIT 5;
```

1. Format: **Table**.
2. Visualization: **Bar chart**, Orientation: **Horizontal**.
3. Title: `Топ-5 категорий по GMV`.
4. Unit **Short**, Decimals **0**, Legend выключить.
5. **Run query → Back to dashboard / Apply**.

Реплика:

> «Суммируем продажи по категориям, сортируем и оставляем пять лидеров».

### 1.5. Фильтр и сохранение — 5:20–6:30

1. Карточку разместите слева, линию справа, категории ниже.
2. Переключите период на **2023-09-01 00:00 → 2023-10-01 00:00**.
3. Покажите обновление всех трёх панелей.
4. **Save dashboard → Продажи интернет-магазина**.

Реплика:

> «Один фильтр управляет всем бордом: каждый SQL-запрос содержит timeFilter».

Документация: [PostgreSQL query editor](https://grafana.com/docs/grafana/latest/datasources/postgres/query-editor/), [создание дашборда](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/create-dashboard/).

## 2. Superset — 6:30

### До демонстрации

1. **Settings → Database Connections → + Database → PostgreSQL**.
2. Если требуется SQLAlchemy URI:

   ```text
   postgresql+psycopg2://postgres:postgres@host.docker.internal:5432/postgres
   ```

3. **Datasets → + Dataset**: подключение, схема `business`, представление `sales_dashboard`.
4. Сохраните датасет. В его настройках колонку **purchase_day** отметьте как Temporal и задайте основной временной колонкой, если доступно соответствующее поле.
5. В Metrics создайте сохранённую метрику **GMV** с SQL-выражением `SUM(gmv)`.

### 2.1. GMV за период — 0:00–1:20

1. **Charts → + Chart → sales_dashboard → Big Number** без Trendline.
2. Metric: **GMV**.
3. Time column: **purchase_day**, если поле показано.
4. Time range: **No filter**.
5. **Update chart / Run → Save**.
6. Имя `GMV за период`; Add to dashboard → создайте `Продажи интернет-магазина`.

Реплика:

> «Метрика уже определена на уровне датасета. В чарте выбираем её и способ отображения».

### 2.2. GMV по дням — 1:20–2:50

1. **Charts → + Chart**, тот же датасет.
2. Тип: **Time-series Line Chart / Line Chart**.
3. Time column / X-axis: **purchase_day**.
4. Time grain: **Day**; Metric: **GMV**.
5. Group by / Dimensions оставить пустым, Time range: **No filter**.
6. **Update chart → Save → GMV по дням**, добавить в созданный борд.

Реплика:

> «Добавили временную детализацию, показатель остался тем же».

### 2.3. Топ-5 категорий — 2:50–4:20

1. Новый чарт на том же датасете, тип **Bar Chart**.
2. X-axis / Dimension: **category_name**; Metric: **GMV**.
3. Sort by: **GMV**, Descending включить; Row limit: **5**.
4. Time column, если показана: **purchase_day**; Time range: **No filter**.
5. Customize → Orientation: **Horizontal**.
6. **Update chart → Save → Топ-5 категорий по GMV**, добавить в тот же борд.

Реплика:

> «Группировка по категории, сумма, сортировка, ограничение — четыре настройки вместо отдельного SQL».

### 2.4. Общий фильтр — 4:20–6:30

1. Откройте борд → **Edit dashboard**, разместите панели.
2. В панели фильтров нажмите **+ Add/Edit filters**.
3. Type: **Time range**, Name: `Период`.
4. Default value → Custom: **2022-10-01 → 2023-11-01**.
5. В **Scoping / Apply to charts** включите все три чарта.
6. Сохраните фильтр и борд, примените период.
7. Переключите диапазон на **2023-09-01 → 2023-10-01**.

Реплика:

> «В Superset область действия фильтра настраивается отдельно. Сейчас он применяется ко всем трём чартам».

**Проверка перед семинаром:** меняется в том числе Big Number. Если нет, проверьте основную временную колонку датасета и temporal filter на `purchase_day` в самом чарте. В версиях, где нет отдельного блока Time, временная колонка задаётся через Filters → `purchase_day` → Temporal range. Начальный диапазон — No filter; диапазон дашборда должен его переопределять.

Документация: [Explore](https://superset.apache.org/user-docs/using-superset/exploring-data/), [дашборды](https://superset.apache.org/user-docs/using-superset/creating-your-first-dashboard/).

## 3. Metabase — 6:30

### До демонстрации

1. **Admin settings → Databases → Add database → PostgreSQL**.
2. Введите параметры из общей таблицы.
3. После создания представления выполните **Sync database schema now**.
4. Убедитесь, что `business.sales_dashboard` видно, `purchase_day` распознано как Date, `gmv` — число.

Все вопросы ниже создаются визуальным конструктором. SQL-параметры не нужны.

### 3.1. Новый борд — 0:00–0:25

**+ New → Dashboard → Продажи интернет-магазина**, сохраните в доступную коллекцию.

Реплика:

> «В Metabase панель начинается с вопроса. Сохраним три вопроса и объединим их на дашборде».

### 3.2. GMV за период — 0:25–1:35

1. **+ New → Question → business.sales_dashboard**.
2. **Summarize → Sum of → gmv**, без Group by.
3. **Visualize → Visualization → Number**.
4. В настройках числа задайте 0 знаков после запятой.
5. **Save → GMV за период**; добавьте в созданный борд.

Реплика:

> «Выбираем сумму стоимости позиций. SQL за нас формирует конструктор».

### 3.3. GMV по дням — 1:35–2:50

1. **+ New → Question → business.sales_dashboard**.
2. **Summarize → Sum of → gmv**.
3. **Group by → purchase_day → Day**. Проверьте, что не стоит Month.
4. **Visualize → Visualization → Line**.
5. **Save → GMV по дням**, добавить на борд.

Реплика:

> «К той же сумме добавили группировку по дню».

### 3.4. Топ-5 категорий — 2:50–4:15

1. **+ New → Question → business.sales_dashboard**.
2. **Summarize → Sum of → gmv**, Group by: **category_name**.
3. После агрегации добавьте **Sort → Sum of gmv → Descending**.
4. Добавьте **Row limit → 5**.
5. **Visualize → Visualization → Row** (горизонтальные столбцы).
6. **Save → Топ-5 категорий по GMV**, добавить на борд.

Реплика:

> «Сначала агрегируем, затем сортируем результат и оставляем пять строк».

### 3.5. Общий фильтр — 4:15–6:30

1. Откройте борд → **Edit**, расположите карточки.
2. **Add filter → Time / Date picker → Date range**, название `Период`.
3. На **каждой из трёх карточек** привяжите фильтр к **sales_dashboard.purchase_day**.
4. Default value: **01.10.2022–31.10.2023**, сохраните дашборд.
5. Переключите период на **01.09.2023–30.09.2023**.

Реплика:

> «Каждый вопрос связан с одним полем даты. Один календарь обновляет все панели».

Здесь обе календарные даты включены. Отсутствие `purchase_day` в результате карточки Number не мешает привязке: вопрос построен конструктором на исходном представлении.

Документация: [агрегация и группировка](https://www.metabase.com/docs/latest/questions/query-builder/summarizing-and-grouping), [фильтры дашборда](https://www.metabase.com/docs/latest/dashboards/filters).

## 4. Redash — 6:30

### До демонстрации

1. Откройте http://localhost:5001, создайте администратора.
2. **Settings → Data Sources → New Data Source → PostgreSQL**.
3. Name: `Интернет-магазин`, параметры подключения из общей таблицы.
4. **Save → Test Connection**.
5. Держите три SQL-запроса ниже открытыми для копирования. Представление `business.sales_dashboard` должно быть создано заранее.

Здесь общий период задаётся SQL-параметром **period** типа **Date Range**. В SQL его границы называются `{{ period.start }}` и `{{ period.end }}`. Обе выбранные календарные даты включаем в выборку.

### 4.1. GMV за период — 0:00–1:30

1. **Create → New Query**; выберите источник `Интернет-магазин`.
2. Вставьте:

```sql
SELECT COALESCE(SUM(gmv), 0) AS gmv
FROM business.sales_dashboard
WHERE purchase_day >= '{{ period.start }}'::date
  AND purchase_day < ('{{ period.end }}'::date + 1);
```

3. В настройках появившегося параметра `period` (шестерёнка) выберите **Type: Date Range**; Title: `Период`.
4. Задайте **2022-10-01 — 2023-10-31**, выполните **Execute**.
5. Сохраните запрос: `GMV за период`.
6. **New Visualization → Counter**.
7. Counter column / Column Name: **gmv**; Count Rows **выключить**; выберите первую строку результата. Decimals: **0**.
8. Сохраните визуализацию. Если запрос остаётся Draft, нажмите **Publish**, чтобы он был доступен при добавлении на борд.

Реплика:

> «Redash работает от SQL: сохраняем запрос, затем визуализацию его результата. Календарь подставляет две границы в условие».

### 4.2. GMV по дням — 1:30–3:00

**Create → New Query**, тот же источник:

```sql
SELECT purchase_day AS day, SUM(gmv) AS gmv
FROM business.sales_dashboard
WHERE purchase_day >= '{{ period.start }}'::date
  AND purchase_day < ('{{ period.end }}'::date + 1)
GROUP BY purchase_day
ORDER BY purchase_day;
```

1. Настройте **period → Date Range**, выберите полный период, **Execute**.
2. Сохраните запрос `GMV по дням`.
3. **New Visualization → Chart**.
4. Chart Type: **Line**, X Column: **day**, Y Columns: **gmv**.
5. Сохраните визуализацию и при необходимости **Publish** запрос.

Реплика:

> «Группировку по дням делает PostgreSQL. В Redash только указываем, какие колонки становятся осями».

### 4.3. Топ-5 категорий — 3:00–4:30

**Create → New Query**, тот же источник:

```sql
SELECT category_name AS category, SUM(gmv) AS gmv
FROM business.sales_dashboard
WHERE purchase_day >= '{{ period.start }}'::date
  AND purchase_day < ('{{ period.end }}'::date + 1)
GROUP BY category_name
ORDER BY gmv DESC, category_name
LIMIT 5;
```

1. Настройте **period → Date Range**, выберите полный период, **Execute**.
2. Сохраните запрос `Топ-5 категорий по GMV`.
3. **New Visualization → Chart → Bar**.
4. X Column: **category**, Y Columns: **gmv**.
5. Отключите **Sort Values**, если включено: нужен порядок SQL по обороту, а не алфавитный.
6. Если в вашей версии есть **Horizontal**, включите. Иначе оставьте вертикальные столбцы: данные и смысл панели те же.
7. Сохраните визуализацию и при необходимости **Publish** запрос.

Реплика:

> «Топ вычисляем после фильтра по датам. При смене периода может измениться не только сумма, но и состав лидеров».

### 4.4. Собрать борд и связать параметры — 4:30–6:30

1. **Create → New Dashboard → Продажи интернет-магазина**.
2. **Add Widget**: выберите запрос `GMV за период` и его визуализацию **Counter**, а не Table.
3. В **Parameters** задайте для `period` источник **New dashboard parameter**, имя `Период`.
4. Добавьте два остальных запроса через **Add Widget**, каждый раз выбирайте созданную визуализацию Chart.
5. Для их `period` выберите **Existing dashboard parameter → Период**.
6. При необходимости исправьте связь: меню карточки **⋮ → Edit Parameters**.
7. Разместите панели, завершите редактирование.
8. Выберите **2023-09-01 — 2023-09-30** и нажмите **Apply Changes**.

Реплика:

> «Три отдельных SQL-параметра связаны с одним параметром дашборда. После Apply Changes пересчитываются все панели».

Важно: одинаковое имя `period` в запросах само по себе не заменяет проверку привязок виджетов. Если на борде три отдельных календаря, настройте для второго и третьего виджета Existing dashboard parameter.

Документация: [Date Range и привязка параметров](https://redash.io/help/user-guide/querying/query-parameters/), [виджеты дашборда](https://redash.io/help/user-guide/dashboards/dashboard-editing/), [визуализации](https://redash.io/help/user-guide/visualizations/visualizations-how-to/).

## 5. DataLens Open Source — 6:30

### До демонстрации

1. Откройте http://localhost:8081, войдите под `admin` (пароль — из настройки стенда).
2. Создайте воркбук **Семинар 10 — продажи**.
3. Внутри: **Создать → Подключение → PostgreSQL**.
4. Host: `host.docker.internal`, Port: `5432`, Database: `postgres`, User / Password: `postgres` / `postgres`, SSL выключить. Проверить и сохранить.
5. **Создать → Датасет**, выберите подключение и перетащите `business.sales_dashboard` на рабочую область источников.
6. На вкладке **Поля** проверьте:

   | Поле | Тип | Агрегация |
   | --- | --- | --- |
   | purchase_day | Дата | Нет |
   | category_name | Строка | Нет |
   | gmv | Число, дробное | Сумма |

7. Сохраните датасет как **Продажи**. Все три чарта должны использовать **этот один датасет**.
8. Заранее проверьте доступность типов **Индикатор**, **Линейная диаграмма**, **Линейчатая диаграмма** в вашей сборке. В нашем Compose `HC=0`, рендерер D3; поддержка типов может отличаться. Если нужного типа нет, решите вопрос до семинара: upstream допускает `HC=1` с соблюдением условий Highcharts, затем `docker compose up -d`. В ходе семиминутного показа конфигурацию не меняем.

### 5.1. GMV за период — 0:00–1:10

1. В датасете **Продажи** нажмите **Создать чарт** (Wizard).
2. Выберите тип **Индикатор**.
3. Перетащите **gmv** в секцию показателя индикатора.
4. Проверьте агрегацию **Сумма**. В форматировании задайте 0 знаков после запятой.
5. **Сохранить → GMV за период** в тот же воркбук.

Реплика:

> «В датасете стоимость позиции объявлена показателем с агрегацией “Сумма”. Индикатор показывает его итог».

### 5.2. GMV по дням — 1:10–2:30

1. Из датасета **Продажи** создайте новый чарт.
2. Тип: **Линейная диаграмма**.
3. **purchase_day → X**, **gmv → Y**.
4. В настройках даты задайте группировку **День**, если она доступна; исходное поле уже имеет тип Date.
5. **purchase_day → Сортировка → По возрастанию**.
6. **Сохранить → GMV по дням**.

Реплика:

> «Измерение на оси X задаёт детализацию. DataLens сам строит агрегирующий запрос».

### 5.3. Топ-5 категорий — 2:30–4:30

1. Из того же датасета создайте чарт **Линейчатая диаграмма** — это горизонтальные столбцы.
2. **category_name → Y**, **gmv → X**.
3. **gmv → Сортировка → По убыванию**.
4. В списке полей чарта нажмите **+ → Поле** и создайте поле `Ранг GMV`:

   ```text
   RANK_UNIQUE(SUM([gmv]), "desc")
   ```

5. Перетащите **Ранг GMV → Фильтры**, задайте **Меньше или равно → 5**.
6. Не добавляйте `purchase_day` на оси или в цвета этого чарта: группировка должна быть только по категории.
7. **Сохранить → Топ-5 категорий по GMV**.

Реплика:

> «Ранжируем категории по сумме продаж и оставляем первые пять. Ранг пересчитывается после отбора исходных данных по периоду».

`RANK_UNIQUE` даёт разные номера даже при равных суммах, поэтому получится не больше пяти категорий. При равенстве на пятом месте состав может отличаться от SQL-топа с другой дополнительной сортировкой. Формулу создаём только в этом чарте; для карточки и линии она не нужна.

### 5.4. Дашборд и селектор — 4:30–6:30

1. В воркбуке **Создать → Дашборд**, название **Продажи интернет-магазина**.
2. В режиме редактирования добавьте три виджета **Чарт**, выбрав сохранённые чарты. При запросе ссылки скопируйте URL соответствующего чарта из воркбука.
3. Добавьте виджет **Селектор**:
   - источник **На основе датасета**;
   - датасет **Продажи**;
   - поле **purchase_day**;
   - тип **Календарь**;
   - **Диапазон** включить;
   - заголовок `Период`;
   - значение по умолчанию **01.10.2022–31.10.2023**.
4. Проверьте **Связи**: селектор должен фильтровать все три чарта. На одном датасете связи обычно создаются автоматически; отключённых связей быть не должно.
5. Разместите селектор сверху, затем число, линию и категории. Сохраните борд.
6. Выберите **01.09.2023–30.09.2023**; если показана кнопка применения, нажмите её.

Реплика:

> «Селектор фильтрует исходные строки по одному полю датасета. Поэтому обновляются и итог, и динамика, и топ категорий».

Если меняется только часть панелей, проверьте, что они созданы на одном датасете и связь от селектора включена. Если топ не реагирует на период, убедитесь, что в формуле ранга не добавлено `BEFORE FILTER BY purchase_day`.

Документация: [индикатор](https://yandex.cloud/en/docs/datalens/visualization-ref/indicator-chart), [RANK_UNIQUE](https://yandex.cloud/ru/docs/datalens/function-ref/RANK_UNIQUE), [фильтрация оконных функций](https://yandex.cloud/en/docs/datalens/concepts/window-function-tutorial), [добавление селектора](https://yandex.cloud/ru/docs/datalens/operations/dashboard/add-selector), [ограничения рендерера Open Source](https://github.com/datalens-tech/datalens).

## 6. Проверка перед выступлением и резервный план

1. Во всех системах выбрать сентябрь 2023 и сравнить карточку GMV с контрольным SQL из раздела 0.
2. Проверить, что после смены периода меняются все три панели, включая число и топ.
3. Для ранжирования использовать **сумму стоимости**, а не Count или сумму количества товаров.
4. В Superset и Metabase проверить, что нет дополнительного фиксированного фильтра текущей недели/месяца в самом чарте.
5. В Redash проверить Date Range и привязку всех трёх `period` к одному параметру борда.
6. В DataLens до занятия проверить рендерер, формулу ранга и связи селектора.
7. Если не укладываетесь в семь минут, пропустите форматирование и перестановку карточек. Сохраните три панели и покажите общий фильтр. Установку и отладку подключений не включайте в демонстрацию.

Реплика для завершения:

> «Показатели и исходные данные одинаковые. Отличается способ описания: SQL и параметры в Grafana/Redash, датасет и визуальный конструктор в Superset, Metabase и DataLens».
