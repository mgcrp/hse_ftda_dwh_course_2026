"""Independent reference calculations for HW03; never used by student DAGs."""
from collections import defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

D = Decimal
TZ = ZoneInfo('Europe/Moscow')
MARTS = {'purchases': 'v_purchase_daily', 'deliveries': 'v_delivery_daily', 'sales': 'v_pharmacy_sales_daily'}
DEPENDENCIES = {
    'purchases': ['v_purchase_line', 'v_sku', 'v_supplier', 'v_distribution_center'],
    'deliveries': ['v_movement', 'v_distribution_center', 'v_pharmacy'],
    'sales': ['v_sale_line', 'v_pharmacy'],
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def day(value):
    require(isinstance(value, datetime), 'Ожидался datetime')
    return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).astimezone(TZ).date()


def ratio(n, d):
    return n / D(d) if d else None


def indexed(rows, fields):
    out = {}
    for r in rows:
        k = tuple(r[f] for f in fields)
        require(all(v is not None for v in k), f'NULL key: {k}')
        require(k not in out, f'Повтор ключа: {k}')
        out[k] = r
    return out


def dim(data, name, key):
    return {k[0]: v for k, v in indexed(data[name], [key]).items()}


def calculate(mart, data, end):
    """All available history <= end, matching the initial backfill requirement."""
    if isinstance(end, str):
        end = date.fromisoformat(end)
    out = {}
    if mart == 'purchases':
        sku = dim(data, 'v_sku', 'sku')
        sup = dim(data, 'v_supplier', 'supplier_bk')
        dc = dim(data, 'v_distribution_center', 'dc_bk')
        indexed(data['v_purchase_line'], ['purchase_bk', 'line_no'])
        for r in data['v_purchase_line']:
            dt = day(r['ordered_at'])
            if dt > end:
                continue
            require(r['quantity'] > 0 and r['unit_cost'] >= 0, 'Некорректная закупка')
            require(abs(r['line_cost'] - r['quantity'] * r['unit_cost']) <= D('.000001'), 'line_cost != quantity * unit_cost')
            require(r['sku'] in sku and r['supplier_bk'] in sup and r['dc_bk'] in dc, 'Нет справочника закупки')
            k = (dt, r['supplier_bk'], r['dc_bk'], r['sku'], r['currency'])
            if k not in out:
                out[k] = dict(zip(['purchase_date','supplier_bk','dc_bk','sku','currency'], k))
                out[k].update(supplier_name=sup[r['supplier_bk']]['supplier_name'], dc_name=dc[r['dc_bk']]['dc_name'],
                              sku_name=sku[r['sku']]['sku_name'], category=sku[r['sku']]['category'],
                              purchase_line_count=0, purchase_qty=D(0), purchase_amount=D(0))
            a = out[k]
            a['purchase_line_count'] += 1
            a['purchase_qty'] += r['quantity']
            a['purchase_amount'] += r['line_cost']
        for a in out.values():
            a['avg_unit_cost'] = ratio(a['purchase_amount'], a['purchase_qty'])
    elif mart == 'deliveries':
        dc = dim(data, 'v_distribution_center', 'dc_bk')
        ph = dim(data, 'v_pharmacy', 'pharmacy_bk')
        indexed(data['v_movement'], ['movement_bk'])
        for r in data['v_movement']:
            dt = day(r['moved_at'])
            if dt > end or (r['movement_type'], r['src_type'], r['dst_type']) != ('transfer','dc','pharmacy'):
                continue
            require(r['qty'] > 0, 'qty <= 0')
            require(r['src_bk'] in dc and r['dst_bk'] in ph, 'Нет справочника доставки')
            k = (dt, r['src_bk'], r['dst_bk'])
            if k not in out:
                out[k] = dict(zip(['delivery_date','dc_bk','pharmacy_bk'], k))
                out[k].update(movement_count=0, delivered_qty=D(0), timed_movement_count=0,
                              delivery_minutes_sum=D(0), late_movement_count=0)
            a = out[k]
            a['movement_count'] += 1
            a['delivered_qty'] += r['qty']
            if r['dispatched_at'] is not None:
                seconds = D(str((r['moved_at'] - r['dispatched_at']).total_seconds()))
                require(seconds >= 0, 'Приёмка раньше отгрузки')
                a['timed_movement_count'] += 1
                a['delivery_minutes_sum'] += seconds / 60
                a['late_movement_count'] += int(seconds > 48 * 3600)
        for a in out.values():
            a['avg_delivery_minutes'] = ratio(a['delivery_minutes_sum'], a['timed_movement_count'])
            a['late_share'] = ratio(D(a['late_movement_count']), a['timed_movement_count'])
    elif mart == 'sales':
        ph = dim(data, 'v_pharmacy', 'pharmacy_bk')
        indexed(data['v_sale_line'], ['receipt_bk', 'line_no'])
        headers, receipts = {}, defaultdict(lambda: {'sale': set(), 'refund': set()})
        for r in data['v_sale_line']:
            dt = day(r['receipt_dt'])
            if dt > end:
                continue
            require(r['doc_type'] in ('sale','refund'), 'Некорректный doc_type')
            require(r['quantity'] > 0 and r['line_amount'] >= 0, 'Отрицательные продажи/возвраты')
            require(r['pharmacy_bk'] in ph, 'Нет аптеки')
            header = (r['receipt_dt'], r['pharmacy_bk'], r['doc_type'], r['currency'])
            require(headers.setdefault(r['receipt_bk'], header) == header, 'Противоречивый заголовок чека')
            k = (dt, r['pharmacy_bk'], r['currency'])
            if k not in out:
                out[k] = dict(zip(['sales_date','pharmacy_bk','currency'], k))
                out[k].update({f: ph[r['pharmacy_bk']][f] for f in ['pharmacy_name','region','city']})
                out[k].update(gross_sales_amount=D(0), refund_amount=D(0), sold_qty=D(0), returned_qty=D(0), rx_net_sales_amount=D(0))
            a = out[k]
            sale = r['doc_type'] == 'sale'
            a['gross_sales_amount' if sale else 'refund_amount'] += r['line_amount']
            a['sold_qty' if sale else 'returned_qty'] += r['quantity']
            receipts[k][r['doc_type']].add(r['receipt_bk'])
            if r['is_rx_snapshot']:
                a['rx_net_sales_amount'] += r['line_amount'] * (1 if sale else -1)
        for k, a in out.items():
            a['sale_receipt_count'] = len(receipts[k]['sale'])
            a['refund_receipt_count'] = len(receipts[k]['refund'])
            a['net_sales_amount'] = a['gross_sales_amount'] - a['refund_amount']
            a['net_qty'] = a['sold_qty'] - a['returned_qty']
            a['avg_sale_receipt'] = ratio(a['gross_sales_amount'], a['sale_receipt_count'])
    else:
        raise ValueError(f'Неизвестная витрина {mart}')
    return list(out.values())


def compare(expected, actual, spec, tolerance=D('.000001')):
    a, b = indexed(expected, spec['key']), indexed(actual, spec['key'])
    require(a.keys() == b.keys(), f'Ключи: отсутствуют {list(a.keys()-b.keys())[:5]}; лишние {list(b.keys()-a.keys())[:5]}')
    for key in a:
        for col, typ in spec['columns'].items():
            x, y = a[key][col], b[key][col]
            if typ['type'] == 'numeric' and x is not None and y is not None:
                equal = abs(x-y) <= tolerance
            else:
                equal = x == y
            require(equal, f'{key}.{col}: ожидалось {x!r}, получено {y!r}')
