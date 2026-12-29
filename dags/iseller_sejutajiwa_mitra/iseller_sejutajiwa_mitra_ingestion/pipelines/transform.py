"""
Transform ingestion harian iSeller Sejuta Jiwa Mitra (sejutajiwamitra.isellershop.com): raw GetOrders -> header + details
DataFrame siap dump.

Copy dari iseller_mitra/iseller_mitra_ingestion/pipelines/transform.py (format API iSeller sama untuk semua toko). Bedanya
cuma sales_type: semua order toko ini 'Sejuta Jiwa'. Logika promo / diskon / combo / split payment dibiarkan sama: per
22-28 Des 2026 toko ini tidak punya promo, diskon, combo, maupun split payment, jadi hasilnya 0, tapi tetap benar kalau
nanti ada.
"""

import datetime

import numpy as np
import pandas as pd
from pytz import timezone

from common.iseller_split_payment import allocate_split_payment

# Dedup key details iSeller (sama dengan iseller_mitra_cleaning/pipelines/dedup_details.py). Row sale/refund beda transactions_type.
# Dedup key details iSeller (sama dengan pipelines/dedup_details.py di project cleaning mitra). Row sale/refund beda transactions_type.
DETAIL_KEY = ['order_id', 'order_detail_id', 'type', 'bundling_id', 'product_id', 'sku',
              'status', 'payment_status', 'transactions_type']

FINAL_DETAIL_COLUMNS = [
    'order_id', 'order_detail_id', 'type', 'bundling_id', 'product_id', 'sku',
    'product_name', 'product_generic_name', 'base_price', 'quantity', 'total_order_amount', 'promotion_name',
    'promotion_amount', 'discount_amount', 'subtotal', 'product_variant_id', 'product_variant_name',
    'product_modifier_id', 'product_modifier_name', 'notes', 'taxable', 'tax_percentage', 'tax_amount',
    'additional_charge', 'total_amount', 'product_type', 'discount_name', 'discount_percentage',
    'promotion_id', 'promotion_type', 'transaction_date', 'order_reference', 'outlet_id', 'outlet_code',
    'outlet_name', 'channel', 'channel_detail', 'order_date', 'closed_date', 'status', 'payment_status',
    'transactions_type', 'transactions_status', 'sales_type', 'transactions_payment_type_name', 'customer_id',
    'customer_first_name', 'customer_last_name', 'customer_phone_number', 'customer_email', 'cashier_id',
    'fulfillment_status', 'load_data_at',
]

# Toko sejutajiwamitra = produk KSJ (Sejuta Jiwa): semua order berlabel sales_type 'Sejuta Jiwa' (keputusan owner 2026-12-29).
SALES_TYPE = 'Sejuta Jiwa'

def _frame(rows, columns):
    """DataFrame dari list dict, kolom `columns` dijamin ada walau rows kosong / key tidak ada."""
    df = pd.DataFrame(rows)
    for col in columns:
        if col not in df.columns:
            df[col] = np.nan
    return df

def _assert_no_duplicate_details(df, combo_count):
    """
    Pengaman sebelum details ditulis ke DL. Duplikat TIDAK dibuang diam-diam (itu menyembunyikan bug),
    tapi pipeline dihentikan.
      - non-combo : unik per DETAIL_KEY (sama dengan dedup key iseller_mitra_dwh)
      - combo     : row per (order, order_detail, transaksi) = jumlah entri product_combos di raw JSON
    """
    if df.empty:
        return
    problems = []

    non_combo = df[df['type'] != 'comboset']
    dup = non_combo[non_combo.duplicated(DETAIL_KEY, keep=False)]
    if len(dup):
        problems.append(f"{dup['order_detail_id'].nunique()} non-combo order_detail rows duplicated in "
                        f"{dup['order_id'].nunique()} orders, e.g. {dup['order_reference'].drop_duplicates().head(3).tolist()}")

    combo = df[df['type'] == 'comboset']
    if len(combo):
        rows = combo.groupby(['order_id', 'order_detail_id', 'transactions_type'], dropna=False).size()
        expected = [max(combo_count.get(odid, 0), 1) for odid in rows.index.get_level_values('order_detail_id')]
        bad = rows[rows.values != np.array(expected)]
        if len(bad):
            problems.append(f"{len(bad)} combo order_detail rows do not match the product_combos count, "
                            f"e.g. order_detail_id {bad.index.get_level_values('order_detail_id')[:3].tolist()}")

    if problems:
        raise ValueError("Duplicated detail rows detected; Data Lake was not written. " + "; ".join(problems))

def _group_per_detail(df, amount_col, join_cols):
    """Gabung banyak promo/discount per order_detail_id: amount di-SUM, kolom teks di-join (nilai unik, urutan asli)."""
    df = df.copy()
    df[amount_col] = pd.to_numeric(df[amount_col], errors='coerce').fillna(0)

    def _join(sep):
        return lambda s: sep.join(dict.fromkeys(str(v) for v in s if pd.notna(v) and str(v) != '')) or np.nan

    agg = {amount_col: 'sum', **{col: _join(sep) for col, sep in join_cols.items()}}
    return df.groupby('order_detail_id', sort=False).agg(agg).reset_index()

def _process_api_data(data, order_id_list, df_products):
    """Process raw API data into cleaned headers and details DataFrames."""
    headers_list_cols = [
        'outlet_id', 'order_reference', 'outlet_code', 'outlet_name', 'order_date', 'closed_date',
        'status', 'channel', 'channel_detail', 'payment_status', 'fulfillment_status', 'notes',
        'customer_id', 'customer_first_name', 'customer_last_name', 'customer_phone_number',
        'customer_email', 'cashier_id', 'total_order_amount', 'total_discount_amount',
        'total_promotion_amount', 'subtotal', 'total_tax_amount', 'total_amount'
    ]

    # Setiap item `data` = list order dari 1 call GetOrders. Combo/promo/discount diberi order_detail_id
    # induknya secara eksplisit. 1 entri product_combos = 1 row, termasuk entri identik (komponen sah).
    header_frames, detail_rows, combo_rows, promo_rows, discount_rows = [], [], [], [], []
    combo_count = {}
    for orders in data:
        if not orders:
            continue
        header_frames.append(pd.json_normalize(orders, record_path=['transactions'], meta=headers_list_cols, meta_prefix='transactions_'))
        for order in orders:
            for detail in order.get('order_details') or []:
                detail_rows.append(detail)
                odid = detail.get('order_detail_id')
                combos = detail.get('product_combos') or []
                combo_count[odid] = len(combos)
                combo_rows += [{**c, 'order_detail_id': odid} for c in combos]
                promo_rows += [{**p, 'order_detail_id': odid} for p in (detail.get('promotions') or [])]
                discount_rows += [{**d, 'order_detail_id': odid} for d in (detail.get('discounts') or [])]

    df_headers = pd.concat(header_frames, ignore_index=True) if header_frames else pd.DataFrame()
    if len(df_headers) == 0:
        return (pd.DataFrame(columns=['order_id', 'fulfillment_status']),
                pd.DataFrame(columns=['order_id', 'sales_type']),
                pd.DataFrame(columns=FINAL_DETAIL_COLUMNS))

    df_details = pd.json_normalize(detail_rows) if detail_rows else pd.DataFrame(columns=['order_id', 'product_id'])
    df_product_combos = _frame(combo_rows, ['order_detail_id', 'product_id', 'product_sku', 'product_name', 'variant_name', 'quantity'])
    # 1 baris per order_detail_id (amount di-SUM) supaya merge ke details tidak fan-out.
    df_promo = _group_per_detail(
        _frame(promo_rows, ['order_detail_id', 'promotion_id', 'promotion_name', 'promotion_type', 'promotion_amount']),
        amount_col='promotion_amount', join_cols={'promotion_id': ', ', 'promotion_name': '-', 'promotion_type': ', '},
    )
    df_discount = _group_per_detail(
        _frame(discount_rows, ['order_detail_id', 'discount_name', 'discount_amount']),
        amount_col='discount_amount', join_cols={'discount_name': ', '},
    )

    # --- Process headers ---
    df_headers = df_headers[['order_id', 'transaction_id', 'transaction_date', 'transactions_order_reference',
        'transactions_outlet_id', 'transactions_outlet_code', 'transactions_outlet_name',
        'transactions_channel', 'transactions_channel_detail', 'transactions_order_date',
        'transactions_closed_date', 'transactions_status', 'transactions_payment_status',
        'transactions_fulfillment_status', 'type', 'status', 'gateway', 'payment_type_name',
        'transactions_notes', 'transactions_customer_id', 'transactions_customer_first_name',
        'transactions_customer_last_name', 'transactions_customer_phone_number',
        'transactions_customer_email', 'transactions_cashier_id', 'transactions_total_order_amount',
        'transactions_total_discount_amount', 'transactions_total_promotion_amount', 'transactions_subtotal',
        'transactions_total_tax_amount', 'transactions_total_amount', 'mdr', 'amount']]

    df_headers.columns = [
        'order_id', 'transaction_id', 'transaction_date', 'order_reference', 'outlet_id', 'outlet_code',
        'outlet_name', 'channel', 'channel_detail', 'order_date', 'closed_date', 'status', 'payment_status',
        'fulfillment_status', 'transactions_type', 'transactions_status', 'transactions_gateway',
        'transactions_payment_type_name', 'notes', 'customer_id', 'customer_first_name', 'customer_last_name',
        'customer_phone_number', 'customer_email', 'cashier_id', 'total_order_amount', 'total_discount_amount',
        'total_promotion_amount', 'subtotal', 'total_tax_amount', 'total_amount', 'mdr', 'tx_amount'
    ]

    df_headers['order_date'] = pd.to_datetime(df_headers['order_date'])
    df_headers['closed_date'] = pd.to_datetime(df_headers['closed_date'])
    df_headers['outlet_code'] = df_headers['outlet_code'].str.zfill(5)
    gmt_plus_7 = timezone('Etc/GMT-7')
    df_headers['transaction_date'] = pd.to_datetime(df_headers['transaction_date'])
    df_headers['transaction_date'] = df_headers['transaction_date'].dt.tz_localize('UTC').dt.tz_convert(gmt_plus_7)

    for col in ['customer_first_name', 'customer_last_name', 'notes']:
        df_headers[col] = df_headers[col].astype(str).apply(lambda x: x.encode('ascii', 'ignore').decode('ascii'))

    df_merged = df_headers.copy()
    df_merged['sales_type'] = SALES_TYPE

    # Split payment / transaksi hantu: nominal header dibagi per porsi pembayaran, details hanya ke 1 transaksi sale
    # (lihat plugins/common/iseller_split_payment.py).
    df_merged, details_header_index = allocate_split_payment(df_merged)
    # Order di-refund sebagian >1x (mis. #4614-1039: sale + 2 refund): header tetap 1 baris per refund,
    # details cukup menempel ke refund pertama (1 salinan sale + 1 salinan refund, sama dengan order 1 refund).
    hdr = df_merged.loc[details_header_index]
    details_header_index = hdr.index[~hdr.duplicated(['order_id', 'transactions_type'])]

    df_final_headers = df_merged[[
        'order_id', 'transaction_id', 'transaction_date', 'order_reference', 'outlet_id', 'outlet_code',
        'outlet_name', 'channel', 'channel_detail', 'order_date', 'closed_date', 'status', 'payment_status',
        'fulfillment_status', 'transactions_type', 'transactions_status', 'transactions_gateway', 'sales_type',
        'transactions_payment_type_name', 'notes', 'customer_id', 'customer_first_name', 'customer_last_name',
        'customer_phone_number', 'customer_email', 'cashier_id', 'total_order_amount', 'total_discount_amount',
        'total_promotion_amount', 'subtotal', 'total_tax_amount', 'total_amount', 'mdr'
    ]]
    df_final_headers['load_data_at'] = datetime.datetime.now()

    order_sales_type = (df_final_headers.loc[df_final_headers['order_id'].isin(order_id_list), ['order_id', 'sales_type']]
                        .drop_duplicates(subset=['order_id']))

    if df_details.empty:
        return df_final_headers, order_sales_type, pd.DataFrame(columns=FINAL_DETAIL_COLUMNS)

    # --- Process details ---
    df_merge_details = df_details.merge(df_promo, on='order_detail_id', how='left')
    df_merge_details = df_merge_details.merge(df_discount, on='order_detail_id', how='left')

    df_merge_details = df_merge_details[['order_id', 'order_detail_id', 'product_id', 'product_name',
        'product_generic_name', 'product_type', 'product_variant_id', 'product_variant_name',
        'product_modifier_id', 'product_modifier_name', 'notes', 'sku', 'fulfillment_status',
        'quantity', 'base_price', 'total_order_amount', 'subtotal', 'additional_charge',
        'discount_percentage', 'discount_order_amount', 'taxable', 'tax_percentage', 'tax_amount',
        'type', 'promotion_id', 'promotion_name', 'promotion_type', 'promotion_amount',
        'discount_name', 'discount_amount_y', 'modifier_product_sku']]

    right_cols = ['order_id', 'transaction_date', 'order_reference', 'outlet_id', 'outlet_code', 'outlet_name',
        'channel', 'channel_detail', 'order_date', 'closed_date', 'status', 'payment_status',
        'fulfillment_status', 'transactions_type', 'transactions_status', 'sales_type',
        'transactions_payment_type_name', 'notes', 'customer_id', 'customer_first_name',
        'customer_last_name', 'customer_phone_number', 'customer_email', 'cashier_id']

    df_details_2 = df_merge_details.merge(df_final_headers.loc[details_header_index, right_cols], on='order_id', how='left')
    df_details_combo = df_details_2.merge(df_product_combos, on='order_detail_id', how='left')
    df_details_combo['bundling_id'] = ''

    for index, row in df_details_combo.iterrows():
        if row['type'] == 'comboset':
            df_details_combo.at[index, 'bundling_id'] = df_details_combo.at[index, 'product_id_x']
            df_details_combo.at[index, 'product_id_x'] = df_details_combo.at[index, 'product_id_y']
            df_details_combo.at[index, 'product_name_x'] = df_details_combo.at[index, 'product_name_y']
            df_details_combo.at[index, 'quantity_x'] = df_details_combo.at[index, 'quantity_y']
            df_details_combo.at[index, 'product_variant_name'] = df_details_combo.at[index, 'variant_name']
            df_details_combo.at[index, 'sku'] = df_details_combo.at[index, 'product_sku']

    df_filtered = df_details_combo[~((df_details_combo['product_modifier_id'] != '') & (df_details_combo['base_price'] == 0))]

    df_filtered = df_filtered[['order_id', 'transaction_date', 'order_reference', 'outlet_id', 'outlet_code',
        'outlet_name', 'channel', 'channel_detail', 'order_date', 'closed_date', 'status', 'payment_status',
        'transactions_type', 'transactions_status', 'sales_type', 'transactions_payment_type_name',
        'customer_id', 'customer_first_name', 'customer_last_name', 'customer_phone_number', 'customer_email',
        'cashier_id', 'order_detail_id', 'product_id_x', 'bundling_id', 'product_name_x', 'product_generic_name',
        'type', 'product_type', 'product_variant_id', 'product_variant_name', 'product_modifier_id',
        'product_modifier_name', 'notes_x', 'sku', 'fulfillment_status_x', 'quantity_x', 'base_price',
        'total_order_amount', 'discount_name', 'discount_percentage', 'discount_order_amount', 'discount_amount_y',
        'promotion_id', 'promotion_name', 'promotion_type', 'promotion_amount', 'subtotal', 'taxable',
        'tax_percentage', 'tax_amount', 'additional_charge', 'modifier_product_sku']]

    df_filtered.columns = ['order_id', 'transaction_date', 'order_reference', 'outlet_id', 'outlet_code',
        'outlet_name', 'channel', 'channel_detail', 'order_date', 'closed_date', 'status', 'payment_status',
        'transactions_type', 'transactions_status', 'sales_type', 'transactions_payment_type_name',
        'customer_id', 'customer_first_name', 'customer_last_name', 'customer_phone_number', 'customer_email',
        'cashier_id', 'order_detail_id', 'product_id', 'bundling_id', 'product_name', 'product_generic_name',
        'type', 'product_type', 'product_variant_id', 'product_variant_name', 'product_modifier_id',
        'product_modifier_name', 'notes', 'sku', 'fulfillment_status', 'quantity', 'base_price',
        'total_order_amount', 'discount_name', 'discount_percentage', 'discount_order_amount', 'discount_amount',
        'promotion_id', 'promotion_name', 'promotion_type', 'promotion_amount', 'subtotal', 'taxable',
        'tax_percentage', 'tax_amount', 'additional_charge', 'modifier_product_sku']

    df_filtered = pd.merge(df_filtered, df_products[['product_id', 'price']], on='product_id', how='left')

    # Tax/amount calculations
    numeric_columns = df_filtered.select_dtypes(include='number').columns
    string_columns = df_filtered.select_dtypes(include='object').columns
    df_filtered[numeric_columns] = df_filtered[numeric_columns].fillna(0)
    df_filtered[string_columns] = df_filtered[string_columns].fillna('')

    # Tarif pajak dari API: `tax_percentage` per order_detail (untuk combo = tarif level paket).
    df_filtered['tax_rate'] = pd.to_numeric(df_filtered['tax_percentage'], errors='coerce').fillna(0) / 100
    df_filtered['divisor'] = 1 + df_filtered['tax_rate']
    print(f"        Tarif pajak dari API (tax_percentage -> jumlah row): {df_filtered['tax_percentage'].value_counts().to_dict()}")

    # Combo: nilai paket dari API (total_order_amount level detail, sebelum pajak) dibagi ke komponen
    # proporsional harga master x qty. Harga master hanya bobot -> total komponen = harga paket = header.
    # Kalau ada komponen tanpa harga master, paket dibagi rata.
    is_combo = df_filtered['type'] == 'comboset'
    df_filtered['combo_share'] = 1.0
    if is_combo.any():
        combo = df_filtered[is_combo]
        key = [combo['order_detail_id'], combo['transactions_type']]
        weight = (combo['price'] * combo['quantity']).clip(lower=0)
        all_priced = (weight > 0).groupby(key).transform('all')
        share = np.where(all_priced,
                         weight / weight.groupby(key).transform('sum'),
                         1 / weight.groupby(key).transform('size'))
        df_filtered.loc[is_combo, 'combo_share'] = share
        df_filtered.loc[is_combo, 'total_order_amount'] = combo['total_order_amount'] * share

    def calculate_new_amount(group, amount_column):
        # 1 group = 1 order_detail dalam 1 transaksi -> tarif pajaknya sama (dari API)
        divisor = group['divisor'].iloc[0]
        if (group['type'] == 'comboset').all():
            # promo/diskon paket dibagi dengan bobot yang sama, supaya komponen murah tidak jadi minus
            return group[amount_column] * group['combo_share'] / divisor
        return group[amount_column] / len(group) / divisor

    # Group per (order_detail_id, transactions_type): row sale & refund dihitung terpisah.
    # Kalau per order_detail_id saja, order ber-refund cuma kena 1/2 promo/diskon di tiap row.
    detail_key = ['order_detail_id', 'transactions_type']

    # Diskon diambil dari total array `discounts[]` API (kolom discount_amount hasil _group_per_detail), bukan
    # discount_order_amount: diskon per item "Custom ..." (diskon manual kasir) tidak masuk ke discount_order_amount,
    # termasuk saat 1 detail punya "Order Custom" + "Custom" sekaligus. Khusus Mitra; Pusat tetap discount_order_amount
    # karena di Pusat Jiwapoint tercatat 2x di discounts[].
    df_filtered['discount_base'] = pd.to_numeric(df_filtered['discount_amount'], errors='coerce').fillna(0)

    df_filtered['discount_amount_new'] = df_filtered.groupby(detail_key)['discount_base'].transform(
        lambda x: calculate_new_amount(df_filtered.loc[x.index], 'discount_base')
    )
    df_filtered['promotion_amount_new'] = df_filtered.groupby(detail_key)['promotion_amount'].transform(
        lambda x: calculate_new_amount(df_filtered.loc[x.index], 'promotion_amount')
    )
    df_filtered['subtotal'] = df_filtered['total_order_amount'] - df_filtered['discount_amount_new'] - df_filtered['promotion_amount_new']
    df_filtered['tax_amount'] = df_filtered['subtotal'] * df_filtered['tax_rate']
    df_filtered['total_amount'] = df_filtered['subtotal'] + df_filtered['tax_amount']
    df_filtered.drop(columns=['divisor', 'tax_rate', 'discount_base'], inplace=True)

    df_final_details = df_filtered[['order_id', 'order_detail_id', 'type', 'bundling_id', 'product_id', 'sku',
        'product_name', 'product_generic_name', 'base_price', 'quantity', 'total_order_amount', 'promotion_name',
        'promotion_amount_new', 'discount_amount_new', 'subtotal', 'product_variant_id', 'product_variant_name',
        'product_modifier_id', 'product_modifier_name', 'notes', 'taxable', 'tax_percentage', 'tax_amount',
        'additional_charge', 'total_amount', 'product_type', 'discount_name', 'discount_percentage',
        'promotion_id', 'promotion_type', 'transaction_date', 'order_reference', 'outlet_id', 'outlet_code',
        'outlet_name', 'channel', 'channel_detail', 'order_date', 'closed_date', 'status', 'payment_status',
        'transactions_type', 'transactions_status', 'sales_type', 'transactions_payment_type_name', 'customer_id',
        'customer_first_name', 'customer_last_name', 'customer_phone_number', 'customer_email', 'cashier_id',
        'fulfillment_status', 'modifier_product_sku']]

    df_final_details.columns = ['order_id', 'order_detail_id', 'type', 'bundling_id', 'product_id', 'sku',
        'product_name', 'product_generic_name', 'base_price', 'quantity', 'total_order_amount', 'promotion_name',
        'promotion_amount', 'discount_amount', 'subtotal', 'product_variant_id', 'product_variant_name',
        'product_modifier_id', 'product_modifier_name', 'notes', 'taxable', 'tax_percentage', 'tax_amount',
        'additional_charge', 'total_amount', 'product_type', 'discount_name', 'discount_percentage',
        'promotion_id', 'promotion_type', 'transaction_date', 'order_reference', 'outlet_id', 'outlet_code',
        'outlet_name', 'channel', 'channel_detail', 'order_date', 'closed_date', 'status', 'payment_status',
        'transactions_type', 'transactions_status', 'sales_type', 'transactions_payment_type_name', 'customer_id',
        'customer_first_name', 'customer_last_name', 'customer_phone_number', 'customer_email', 'cashier_id',
        'fulfillment_status', 'modifier_product_sku']

    df_final_details['load_data_at'] = datetime.datetime.now()
    df_final_details['notes'] = df_final_details['notes'].astype(str).apply(lambda x: x.encode('ascii', 'ignore').decode('ascii'))
    df_final_details.loc[df_final_details['modifier_product_sku'] != '', 'sku'] = df_final_details['modifier_product_sku']
    df_final_details.drop(columns=['modifier_product_sku'], inplace=True)

    # Sengaja TANPA drop_duplicates: row kembar di sini adalah komponen combo identik (sah) atau
    # baris sale/refund. Lihat KNOWLEDGE_comboset_komponen_identik_vs_duplicate.md di project cleaning mitra.
    details_cleaned = df_final_details[df_final_details['order_id'].isin(order_id_list)]
    _assert_no_duplicate_details(details_cleaned, combo_count)

    return df_final_headers, order_sales_type, details_cleaned[FINAL_DETAIL_COLUMNS]

def transform_orders(data, df_products):
    """
    data: list hasil GetOrders (1 item = list order dari 1 panggilan; None/[] dilewati).
    Return (df_final_headers, df_final_details) untuk order di `data` yang punya transaksi.

    Order TANPA transaksi (belum dibayar / belum ada pembayaran saat ditarik) tidak punya baris header, jadi
    tidak dimasukkan sama sekali: details tanpa header menghasilkan baris dengan kolom header kosong
    (transactions_type '', sales_type '', dst.) dan meleset dari akurasi. Order itu akan tertarik di run
    berikutnya kalau transaksinya sudah ada.
    """
    order_ids = list({order['order_id'] for orders in data if orders for order in orders})
    df_headers, _order_sales_type, df_details = _process_api_data(data, order_ids, df_products)
    if 'transaction_id' not in df_headers.columns or df_headers.empty:
        print(f"        {len(order_ids):,} order tanpa transaksi (belum dibayar): tidak dimasukkan")
        return pd.DataFrame(), pd.DataFrame()
    df_headers = df_headers.drop_duplicates(subset=['order_id', 'transaction_id']).reset_index(drop=True)
    with_header = df_details['order_id'].isin(df_headers['order_id'])
    n_no_tx = df_details.loc[~with_header, 'order_id'].nunique()
    if n_no_tx:
        print(f"        {n_no_tx:,} order tanpa transaksi (belum dibayar): details-nya tidak dimasukkan")
    return df_headers, df_details[with_header].reset_index(drop=True)
