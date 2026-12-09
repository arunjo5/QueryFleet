SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM customer, orders, lineitem, supplier, nation, region
WHERE o_custkey = c_custkey
  AND o_orderkey = l_orderkey
  AND s_suppkey = l_suppkey
  AND s_nationkey = c_nationkey
  AND n_nationkey = s_nationkey
  AND r_regionkey = n_regionkey
  AND r_name = 'ASIA'
  AND o_orderdate >= DATE '1994-01-01'
  AND o_orderdate < DATE '1994-01-01' + INTERVAL '1 year'
GROUP BY n_name
ORDER BY revenue DESC;
