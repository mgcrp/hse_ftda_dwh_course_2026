## Семинар 10 - BI-системы

Пошаговые сценарии одного борда в Grafana, Superset, Metabase, Redash и DataLens:
[«Продажи интернет-магазина» — по 6–7 минут на систему](bi_dashboard_walkthroughs.md).

#### 1) Postgres

В семинаре использовалась база интернет-магазина<br>
Тут должны быть команды для поднятия вашей БД<br>
```bash
docker-compose up -d postgres_primary
docker-compose up -d postgres_secondary
```

#### 2) Prometheus + Grafana

- `cd demo_prometeus_grafana_pg/`
- Смотрим в `docker-compose.yaml`
- Смотрим в конфиг Prometheus - `prometheus.yml`<br>

```yaml
global:
    scrape_interval: 15s
    evaluation_interval: 15s

scrape_configs:
    - job_name: prometheus
      static_configs:
        - targets: ['localhost:9090']

    - job_name: postgres-exporter
      static_configs:
        - targets: ['postgres-exporter:9187']
```
Здесь:
- scrape_interval - раз в какое время ходить к хостам и забирать метрики
- evaluation_interval - раз в какое время агрегировать метрики и дампить в хранилище
- scrape_configs - сервисы, куда мы ходим за метриками
- job_name - название сервиса
- targets - порт экспортера на стороне сервиса

- `docker-compose up -d`

- Что получим:
    1) Prometheus - localhost:9090
    2) Grafana - localhost:3000 (admin:admin)
    3) Добавляем подключение из Grafana в Prometheus
       1) http://host.docker.internal:9090
       2) disable tls
    4) https://grafana.com/grafana/dashboards/9628-postgresql-database/
    5) Добавляем подключение из Grafana в Postgres
    6) Играем с postgres

#### 3) Plotly Dash

- python3 -m venv plotly_env
- source plotly_env/bin/activate
- pip install -r requirements.txt

#### 4) Streamlit

- python3 -m venv streamlit_env
- source streamlit_env/bin/activate
- pip install streamlit
- streamlit hello


#### 5) Superset

- Инструкция - https://superset.apache.org/docs/installation/installing-superset-using-docker-compose/
- `git clone https://github.com/apache/superset.git`
- `git checkout 3.0.0`
- `docker compose -f docker-compose-non-dev.yml pull`
- `docker compose -f docker-compose-non-dev.yml up`

Как работать:
- Создаем подключение
- Создаем датасет, используя подключение
- Создаем чарт, используя датасет
- Создаем борд, используя чарты


#### 6) Metabase

- `docker pull metabase/metabase:latest`
- `docker run -d -p 12345:3000 --name metabase metabase/metabase`
- Остальное - справится даже ребенок

#### 7) Tableau

- https://public.tableau.com/app/profile/brian.moore7221/viz/RubiksCube/RubiksCube
- https://public.tableau.com/app/discover

#### 8) Redash, DataLens и FineBI в Docker Compose

Каждый стенд находится в отдельном каталоге и подключается к уже запущенной
учебной PostgreSQL через `host.docker.internal:5432` (`postgres/postgres`, БД `postgres`).
Внутренние PostgreSQL Redash и DataLens хранят только их собственные метаданные.

| Система | Инструкция | Адрес | Запуск из каталога |
| --- | --- | --- | --- |
| Redash | [demo_redash](demo_redash/README.md) | http://localhost:5001 | `docker compose up -d` |
| DataLens | [demo_datalens](demo_datalens/README.md) | http://localhost:8081 | `cp .env.example .env`, затем `docker compose up -d` |
| FineBI 6.0 | [demo_finebi](demo_finebi/README.md) | http://localhost:8082/webroot/decision | После добавления дистрибутива: `docker compose up -d --build` |

Для FineBI требуется папка `webroot` из Linux-дистрибутива производителя — в репозитории её нет.
Демонстрационные пароли и настройки рассчитаны на локальный семинар.
Стенды требовательны к памяти; для демонстрации удобно запускать их по очереди.
