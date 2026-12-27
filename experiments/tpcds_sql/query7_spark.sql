SELECT
    i.i_item_id,
    AVG(s.ss_quantity) AS agg1,
    AVG(s.ss_list_price) AS agg2,
    AVG(s.ss_coupon_amt) AS agg3,
    AVG(s.ss_sales_price) AS agg4
FROM store_sales s
JOIN date_dim d
    ON s.ss_sold_date_sk = d.d_date_sk
JOIN item i
    ON s.ss_item_sk = i.i_item_sk
JOIN customer_demographics cd
    ON s.ss_cdemo_sk = cd.cd_demo_sk
JOIN promotion p
    ON s.ss_promo_sk = p.p_promo_sk
WHERE cd.cd_gender = 'F'
  AND cd.cd_marital_status = 'W'
  AND cd.cd_education_status = 'Primary'
  AND (p.p_channel_email = 'N' OR p.p_channel_event = 'N')
  AND d.d_year = 1998
GROUP BY i.i_item_id
ORDER BY i.i_item_id
LIMIT 100;
