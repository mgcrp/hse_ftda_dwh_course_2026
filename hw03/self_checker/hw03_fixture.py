"""Public deterministic fixture payload; adapters write these facts into their own DDS."""
from datetime import date, datetime, timedelta
from decimal import Decimal


def decode_row(row, columns):
    r=dict(row)
    for k,c in columns.items():
        v=r[k]
        if v is None: continue
        if c['type']=='numeric': r[k]=Decimal(str(v))
        elif c['type']=='timestamptz': r[k]=datetime.fromisoformat(v) if isinstance(v,str) else v
        elif c['type']=='date': r[k]=date.fromisoformat(v) if isinstance(v,str) else v
    return r


def seed_rows(p,end):
    end=date.fromisoformat(end) if isinstance(end,str) else end
    d0=end-timedelta(days=2); d1=end-timedelta(days=1)
    at=lambda d,h=12:f'{d}T{h:02d}:00:00+03:00'
    data={
        'v_sku':[dict(sku=p+'-SKU',sku_name='Тестовый товар',category='otc')],
        'v_supplier':[dict(supplier_bk=p+'-SUP',supplier_name='Тестовый поставщик')],
        'v_distribution_center':[dict(dc_bk=p+'-DC',dc_name='Тестовый РЦ')],
        'v_pharmacy':[dict(pharmacy_bk=p+'-'+x,pharmacy_name='Аптека '+x,region='Тестовый регион',city='Тестовый город') for x in ('A','B')],
        'v_purchase_line':[], 'v_movement':[], 'v_sale_line':[]}
    for i,(dt,q,c) in enumerate([(d0,'1','100'),(d0,'9','200'),(d1,'2','50'),(end,'3','10')]):
        data['v_purchase_line'].append(dict(purchase_bk=p+f'-PO{i}',line_no=1,supplier_bk=p+'-SUP',dc_bk=p+'-DC',sku=p+'-SKU',ordered_at=at(dt),quantity=q,unit_cost=c,line_cost=str(Decimal(q)*Decimal(c)),currency='RUB'))
    for i,(dt,ph,hours) in enumerate([(d0,'A',48),(d0,'A',49),(d0,'B',None),(d1,'A',2),(end,'B',4)]):
        moved=datetime.fromisoformat(at(dt))
        data['v_movement'].append(dict(movement_bk=p+f'-MV{i}',movement_type='transfer',src_type='dc',src_bk=p+'-DC',dst_type='pharmacy',dst_bk=p+'-'+ph,qty='2',moved_at=moved.isoformat(),dispatched_at=(moved-timedelta(hours=hours)).isoformat() if hours is not None else None))
    # two lines in one receipt; refund on another day; untouched pharmacy in same day
    for i,(dt,ph,doc,receipt,line,amt,rx) in enumerate([(d0,'A','sale',0,1,'100',True),(d0,'A','sale',0,2,'200',False),(d0,'B','sale',1,1,'50',False),(d1,'A','refund',2,1,'100',True),(end,'B','sale',3,1,'80',True)]):
        data['v_sale_line'].append(dict(receipt_bk=p+f'-RC{receipt}',line_no=line,pharmacy_bk=p+'-'+ph,receipt_dt=at(dt),doc_type=doc,currency='RUB',quantity='1',line_amount=amt,is_rx_snapshot=rx))
    return data


def expected_case(prefix,end,case):
    """Independent exact postconditions for each cumulative fixture phase."""
    data=seed_rows(prefix,end)
    if case in ('correct','move','delete'):
        data['v_purchase_line'][0].update(quantity='2',line_cost='200')
        data['v_movement'][0]['qty']='3'
        data['v_sale_line'][0]['line_amount']='120'
    if case in ('move','delete'):
        for name,index,fields in [('v_purchase_line',2,['ordered_at']),('v_movement',3,['moved_at','dispatched_at']),('v_sale_line',3,['receipt_dt'])]:
            for field in fields:
                data[name][index][field]=(datetime.fromisoformat(data[name][index][field])+timedelta(days=1)).isoformat()
    if case=='delete':
        data['v_purchase_line']=data['v_purchase_line'][:2]
        data['v_movement']=data['v_movement'][:3]
        data['v_sale_line']=data['v_sale_line'][:3]
    return data
