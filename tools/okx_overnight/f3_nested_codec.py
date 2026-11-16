"""Exact Parquet fixture comparison allowing ONLY documented list-child labels.

Parquet's compliant LIST encoding calls its child `element`; Arrow-created
lists commonly call it `item`. Preserve field types, nullability, metadata,
struct names, values, order and precision. No production data is rewritten.
"""

def canonical_schema(schema):
    import pyarrow as pa
    def field(value,*,list_child=False):
        name='element' if list_child and value.name in {'item','element'} else value.name
        return pa.field(name,kind(value.type),nullable=value.nullable,metadata=value.metadata)
    def kind(value):
        if pa.types.is_list(value):return pa.list_(field(value.value_field,list_child=True))
        if pa.types.is_large_list(value):return pa.large_list(field(value.value_field,list_child=True))
        if pa.types.is_fixed_size_list(value):return pa.list_(field(value.value_field,list_child=True),value.list_size)
        if pa.types.is_struct(value):return pa.struct([field(member) for member in value])
        return value
    return pa.schema([field(value) for value in schema],metadata=schema.metadata)

def exact_roundtrip(expected,actual):
    if not canonical_schema(expected.schema).equals(canonical_schema(actual.schema),check_metadata=True):
        raise ValueError('F3_CODEC_SCHEMA_DIFFERENCE_BEYOND_ITEM_ELEMENT_LABEL')
    # Types/nullability/metadata are already identical under that one mapping;
    # safe cast restores names only, not a numeric type/precision conversion.
    if not actual.cast(expected.schema,safe=True).equals(expected,check_metadata=True):
        raise ValueError('F3_CODEC_VALUES_OR_ORDER_DIFFER')
    return True

def codec_fixture():
    import pyarrow as pa
    import pyarrow.parquet as pq
    from collectors.okx.numeric_archive import table_for
    from loaders.okx_derivative_books import quote_row,quote_schema
    start=1791158400000
    numeric=table_for([[0,0,'ETH-USD-261127-2000-C',0,start,
        [(100000000,1000000000,1)],[(110000000,2000000000,2)]]])
    quote=pa.Table.from_pylist([quote_row('ETH-USD-261127-2000-C',start,
        [(100000000,1000000000,1)],[(110000000,2000000000,2)])],schema=quote_schema())
    for table in (numeric,quote):
        output=pa.BufferOutputStream();pq.write_table(table,output,compression='zstd')
        actual=pq.read_table(pa.BufferReader(output.getvalue()),use_threads=False)
        exact_roundtrip(table,actual)
    return dict(status='ACTUAL_ARROW24_SYNTHETIC_CODEC_PASS_NOT_MARKET_DATA',tables=2,
        permitted_difference='LIST_CHILD_ITEM_ELEMENT_ONLY',production_data_changed=False)
