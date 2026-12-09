-- PostgreSQL oracle, after terminal commit
SELECT id, status, amount_cents, md5(items) FROM public.orders ORDER BY id;

-- PostgreSQL transaction 1, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 1 AND 500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 2, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 501 AND 1000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 3, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 1001 AND 1500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 4, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 1501 AND 2000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 5, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 2001 AND 2500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 6, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 2501 AND 3000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 7, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 3001 AND 3500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 8, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 3501 AND 4000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 9, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 4001 AND 4500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 10, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 4501 AND 5000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 11, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 5001 AND 5500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 12, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 5501 AND 6000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 13, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 6001 AND 6500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 14, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 6501 AND 7000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 15, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 7001 AND 7500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 16, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 7501 AND 8000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 17, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 8001 AND 8500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 18, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 8501 AND 9000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 19, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 9001 AND 9500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 20, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 9501 AND 10000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 21, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 10001 AND 10500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 22, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 10501 AND 11000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 23, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 11001 AND 11500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 24, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 11501 AND 12000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 25, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 12001 AND 12500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 26, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 12501 AND 13000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 27, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 13001 AND 13500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 28, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 13501 AND 14000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 29, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 14001 AND 14500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 30, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 14501 AND 15000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 31, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 15001 AND 15500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 32, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 15501 AND 16000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 33, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 16001 AND 16500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 34, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 16501 AND 17000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 35, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 17001 AND 17500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 36, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 17501 AND 18000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 37, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 18001 AND 18500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 38, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 18501 AND 19000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 39, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 19001 AND 19500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 40, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 19501 AND 20000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 41, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 20001 AND 20500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 42, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 20501 AND 21000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 43, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 21001 AND 21500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 44, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 21501 AND 22000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 45, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 22001 AND 22500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 46, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 22501 AND 23000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 47, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 23001 AND 23500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 48, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 23501 AND 24000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 49, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 24001 AND 24500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 50, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 24501 AND 25000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 51, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 25001 AND 25500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 52, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 25501 AND 26000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 53, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 26001 AND 26500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 54, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 26501 AND 27000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 55, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 27001 AND 27500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 56, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 27501 AND 28000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 57, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 28001 AND 28500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 58, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 28501 AND 29000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 59, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 29001 AND 29500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 60, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 29501 AND 30000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 61, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 30001 AND 30500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 62, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 30501 AND 31000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 63, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 31001 AND 31500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 64, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 31501 AND 32000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 65, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 32001 AND 32500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 66, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 32501 AND 33000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 67, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 33001 AND 33500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 68, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 33501 AND 34000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 69, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 34001 AND 34500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 70, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 34501 AND 35000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 71, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 35001 AND 35500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 72, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 35501 AND 36000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 73, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 36001 AND 36500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 74, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 36501 AND 37000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 75, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 37001 AND 37500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 76, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 37501 AND 38000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 77, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 38001 AND 38500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 78, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 38501 AND 39000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 79, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 39001 AND 39500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 80, lifecycle
BEGIN;
UPDATE public.orders SET status='paid' WHERE id BETWEEN 39501 AND 40000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 81, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 1 AND 500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 82, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 501 AND 1000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 83, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 1001 AND 1500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 84, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 1501 AND 2000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 85, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 2001 AND 2500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 86, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 2501 AND 3000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 87, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 3001 AND 3500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 88, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 3501 AND 4000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 89, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 4001 AND 4500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 90, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 4501 AND 5000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 91, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 5001 AND 5500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 92, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 5501 AND 6000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 93, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 6001 AND 6500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 94, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 6501 AND 7000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 95, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 7001 AND 7500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 96, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 7501 AND 8000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 97, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 8001 AND 8500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 98, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 8501 AND 9000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 99, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 9001 AND 9500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 100, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 9501 AND 10000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 101, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 10001 AND 10500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 102, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 10501 AND 11000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 103, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 11001 AND 11500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 104, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 11501 AND 12000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 105, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 12001 AND 12500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 106, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 12501 AND 13000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 107, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 13001 AND 13500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 108, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 13501 AND 14000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 109, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 14001 AND 14500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 110, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 14501 AND 15000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 111, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 15001 AND 15500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 112, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 15501 AND 16000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 113, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 16001 AND 16500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 114, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 16501 AND 17000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 115, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 17001 AND 17500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 116, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 17501 AND 18000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 117, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 18001 AND 18500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 118, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 18501 AND 19000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 119, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 19001 AND 19500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 120, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 19501 AND 20000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 121, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 20001 AND 20500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 122, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 20501 AND 21000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 123, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 21001 AND 21500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 124, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 21501 AND 22000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 125, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 22001 AND 22500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 126, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 22501 AND 23000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 127, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 23001 AND 23500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 128, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 23501 AND 24000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 129, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 24001 AND 24500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 130, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 24501 AND 25000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 131, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 25001 AND 25500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 132, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 25501 AND 26000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 133, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 26001 AND 26500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 134, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 26501 AND 27000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 135, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 27001 AND 27500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 136, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 27501 AND 28000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 137, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 28001 AND 28500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 138, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 28501 AND 29000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 139, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 29001 AND 29500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 140, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 29501 AND 30000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 141, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 30001 AND 30500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 142, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 30501 AND 31000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 143, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 31001 AND 31500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 144, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 31501 AND 32000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 145, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 32001 AND 32500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 146, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 32501 AND 33000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 147, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 33001 AND 33500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 148, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 33501 AND 34000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 149, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 34001 AND 34500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 150, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 34501 AND 35000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 151, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 35001 AND 35500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 152, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 35501 AND 36000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 153, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 36001 AND 36500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 154, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 36501 AND 37000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 155, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 37001 AND 37500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 156, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 37501 AND 38000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 157, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 38001 AND 38500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 158, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 38501 AND 39000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 159, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 39001 AND 39500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 160, lifecycle
BEGIN;
UPDATE public.orders SET status='shipped' WHERE id BETWEEN 39501 AND 40000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 161, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 1 AND 500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 162, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 501 AND 1000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 163, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 1001 AND 1500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 164, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 1501 AND 2000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 165, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 2001 AND 2500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 166, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 2501 AND 3000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 167, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 3001 AND 3500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 168, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 3501 AND 4000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 169, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 4001 AND 4500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 170, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 4501 AND 5000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 171, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 5001 AND 5500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 172, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 5501 AND 6000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 173, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 6001 AND 6500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 174, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 6501 AND 7000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 175, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 7001 AND 7500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 176, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 7501 AND 8000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 177, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 8001 AND 8500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 178, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 8501 AND 9000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 179, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 9001 AND 9500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 180, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 9501 AND 10000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 181, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 10001 AND 10500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 182, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 10501 AND 11000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 183, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 11001 AND 11500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 184, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 11501 AND 12000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 185, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 12001 AND 12500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 186, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 12501 AND 13000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 187, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 13001 AND 13500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 188, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 13501 AND 14000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 189, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 14001 AND 14500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 190, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 14501 AND 15000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 191, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 15001 AND 15500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 192, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 15501 AND 16000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 193, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 16001 AND 16500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 194, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 16501 AND 17000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 195, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 17001 AND 17500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 196, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 17501 AND 18000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 197, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 18001 AND 18500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 198, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 18501 AND 19000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 199, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 19001 AND 19500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 200, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 19501 AND 20000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 201, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 20001 AND 20500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 202, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 20501 AND 21000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 203, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 21001 AND 21500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 204, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 21501 AND 22000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 205, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 22001 AND 22500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 206, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 22501 AND 23000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 207, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 23001 AND 23500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 208, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 23501 AND 24000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 209, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 24001 AND 24500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 210, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 24501 AND 25000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 211, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 25001 AND 25500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 212, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 25501 AND 26000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 213, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 26001 AND 26500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 214, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 26501 AND 27000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 215, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 27001 AND 27500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 216, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 27501 AND 28000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 217, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 28001 AND 28500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 218, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 28501 AND 29000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 219, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 29001 AND 29500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 220, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 29501 AND 30000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 221, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 30001 AND 30500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 222, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 30501 AND 31000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 223, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 31001 AND 31500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 224, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 31501 AND 32000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 225, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 32001 AND 32500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 226, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 32501 AND 33000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 227, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 33001 AND 33500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 228, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 33501 AND 34000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 229, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 34001 AND 34500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 230, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 34501 AND 35000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 231, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 35001 AND 35500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 232, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 35501 AND 36000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 233, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 36001 AND 36500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 234, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 36501 AND 37000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 235, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 37001 AND 37500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 236, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 37501 AND 38000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 237, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 38001 AND 38500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 238, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 38501 AND 39000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 239, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 39001 AND 39500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 240, lifecycle
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id BETWEEN 39501 AND 40000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 241, items_edit
BEGIN;
UPDATE public.orders SET items=CASE WHEN id=2001 THEN ''
 ELSE public.article4_items('edit', id) END WHERE id BETWEEN 2 AND 501;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 242, items_edit
BEGIN;
UPDATE public.orders SET items=CASE WHEN id=2001 THEN ''
 ELSE public.article4_items('edit', id) END WHERE id BETWEEN 502 AND 1001;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 243, items_edit
BEGIN;
UPDATE public.orders SET items=CASE WHEN id=2001 THEN ''
 ELSE public.article4_items('edit', id) END WHERE id BETWEEN 1002 AND 1501;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 244, items_edit
BEGIN;
UPDATE public.orders SET items=CASE WHEN id=2001 THEN ''
 ELSE public.article4_items('edit', id) END WHERE id BETWEEN 1502 AND 2001;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 245, post_edit_patch
BEGIN;
UPDATE public.orders SET amount_cents=amount_cents+1 WHERE id=2;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 246, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 100001 AND 100500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 247, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 100501 AND 101000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 248, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 101001 AND 101500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 249, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 101501 AND 102000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 250, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 102001 AND 102500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 251, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 102501 AND 103000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 252, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 103001 AND 103500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 253, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 103501 AND 104000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 254, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 104001 AND 104500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 255, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 104501 AND 105000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 256, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 105001 AND 105500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 257, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 105501 AND 106000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 258, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 106001 AND 106500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 259, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 106501 AND 107000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 260, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 107001 AND 107500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 261, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 107501 AND 108000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 262, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 108001 AND 108500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 263, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 108501 AND 109000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 264, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 109001 AND 109500;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 265, delete
BEGIN;
DELETE FROM public.orders WHERE id BETWEEN 109501 AND 110000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 266, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(200001, 200500) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 267, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(200501, 201000) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 268, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(201001, 201500) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 269, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(201501, 202000) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 270, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(202001, 202500) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 271, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(202501, 203000) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 272, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(203001, 203500) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 273, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(203501, 204000) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 274, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(204001, 204500) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 275, insert
BEGIN;
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series(204501, 205000) AS id;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 276, key_change
BEGIN;
UPDATE public.orders SET id=205001, items=public.article4_items('key_change', 205001)
WHERE id=40001;
SELECT pg_current_xact_id()::text;
COMMIT;

-- PostgreSQL transaction 277, terminal
BEGIN;
UPDATE public.orders SET status='fence' WHERE id=200000;
SELECT pg_current_xact_id()::text;
COMMIT;

-- MergeTree parts limits

SELECT name,value FROM system.merge_tree_settings
WHERE name IN ('parts_to_delay_insert','parts_to_throw_insert','max_parts_in_total')
ORDER BY name

-- Required preflight, selector conflicts
SELECT count() FROM boring_cdc.selector_conflicts_v1

-- Required preflight, event identity conflicts
SELECT count() FROM boring_cdc.event_identity_conflicts_v1

-- Live generation
SELECT capture_epoch,generation FROM boring_cdc.live_generation_v1

-- S0 (unmodified, also the SQL input for S3)
/* Canonical current state; FINAL is intentionally absent. Run the two conflict views as a mandatory preflight. */
WITH selected AS (SELECT generation,promotion_fence FROM boring_cdc.live_generation_v1 WHERE capture_epoch={capture_epoch:UInt64}),
dedup AS
(SELECT *,uniqExact(payload_hash) OVER (PARTITION BY capture_epoch,generation,connector_event_id) payload_variants,row_number() OVER (PARTITION BY capture_epoch,generation,connector_event_id,payload_hash ORDER BY connector_event_id) replay_number FROM boring_cdc.event_history_v1 WHERE capture_epoch={capture_epoch:UInt64} AND generation=(SELECT generation FROM selected) AND logical_table_id={logical_table_id:FixedString(64)}),
valid AS (SELECT * FROM dedup WHERE payload_variants=1 AND replay_number=1),
exploded0 AS
(SELECT v.canonical_key,cell.1 column_id,cell.2 state,cell.3 type_oid,cell.4 typmod,cell.5 value_base64,tuple(v.lsn_u64,v.origin_rank,v.transaction_ordinal,v.mutation_ordinal,v.connector_event_id) source_version FROM valid AS v ARRAY JOIN v.columns AS cell),
exploded AS
(SELECT *,countIf(state IN ('explicit_null','explicit_value')) OVER (PARTITION BY canonical_key,column_id ORDER BY source_version ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) predecessor_count FROM exploded0),
invalid_toast AS (SELECT count() invalid_count FROM exploded WHERE state='unchanged_toast' AND predecessor_count=0),
guard AS (SELECT throwIf((SELECT count() FROM boring_cdc.selector_conflicts_v1 WHERE capture_epoch={capture_epoch:UInt64})>0 OR (SELECT count() FROM boring_cdc.event_identity_conflicts_v1 WHERE capture_epoch={capture_epoch:UInt64} AND generation=(SELECT generation FROM selected))>0 OR (SELECT invalid_count FROM invalid_toast)>0,'BCDC_CH_INTEGRITY_CONFLICT') ok),
latest_operation AS (SELECT canonical_key,argMax(tuple(operation,mutation_kind),tuple(lsn_u64,origin_rank,transaction_ordinal,mutation_ordinal,connector_event_id)) latest_mutation FROM valid GROUP BY canonical_key),
cells AS (SELECT canonical_key,column_id,argMaxIf(tuple(state,type_oid,typmod,value_base64),source_version,state IN ('absent_for_schema','explicit_null','explicit_value')) raw_value FROM exploded GROUP BY canonical_key,column_id),
projected_cells AS (SELECT canonical_key,column_id,if(raw_value.1='absent_for_schema',tuple(if(raw_value.1='absent_for_schema','explicit_null',toString(raw_value.1)),raw_value.2,raw_value.3,if(raw_value.1='absent_for_schema','',raw_value.4)),raw_value) value FROM cells),
rows AS (SELECT o.canonical_key AS canonical_key,o.latest_mutation AS latest_mutation,arraySort(x->x.1,groupArray((c.column_id,c.value.1,c.value.2,c.value.3,c.value.4))) explicit_cells FROM latest_operation o LEFT JOIN projected_cells c ON o.canonical_key=c.canonical_key CROSS JOIN guard GROUP BY o.canonical_key,o.latest_mutation)
SELECT canonical_key,explicit_cells FROM rows WHERE latest_mutation.1!='delete' AND latest_mutation.2!='delete' ORDER BY canonical_key;

-- Runtime readback log sample (query text used only to match batch IDs)

SELECT event_time_microseconds,query_duration_ms,read_rows,read_bytes,result_rows,query
FROM system.query_log
WHERE type='QueryFinish' AND initial_user='boring_cdc_runtime' AND query_kind='Select'
  AND positionCaseInsensitive(query,'FROM boring_cdc.event_history_v1 WHERE')>0
  AND positionCaseInsensitive(query,'AND batch_id =')>0
ORDER BY event_time_microseconds

-- Control fixture bench.orders_full
CREATE TABLE bench.orders_full
(id Int64, status String, amount_cents Int64, items Nullable(String), version UInt64, is_deleted UInt8)
ENGINE=ReplacingMergeTree(version,is_deleted) ORDER BY id
SETTINGS fsync_after_insert=1,fsync_part_directory=1

-- Control fixture bench.orders_naive
CREATE TABLE bench.orders_naive
(id Int64, status String, amount_cents Int64, items Nullable(String), version UInt64, is_deleted UInt8)
ENGINE=ReplacingMergeTree(version,is_deleted) ORDER BY id
SETTINGS fsync_after_insert=1,fsync_part_directory=1

-- Active ClickHouse parts (storage)

SELECT concat(database,'.',table) AS target, count() AS parts, sum(rows) AS rows, sum(bytes_on_disk) AS bytes,
       sum(data_compressed_bytes) AS compressed_bytes, sum(data_uncompressed_bytes) AS uncompressed_bytes
FROM system.parts WHERE active AND (database, table) IN (('boring_cdc','event_history_v1'),('bench','orders_full'),('bench','orders_naive'))
GROUP BY target ORDER BY target

-- PostgreSQL relation size (storage)
SELECT pg_total_relation_size('public.orders')

-- S3 view DDL (generated)
CREATE VIEW bench.`orders_current` AS
SELECT
    CAST(if(cells.c0.2 = 'explicit_value', reinterpretAsInt64(reverse(base64URLDecode(cells.c0.5))), NULL) AS Int64) AS `id`,
    CAST(if(cells.c1.2 = 'explicit_value', base64URLDecode(cells.c1.5), NULL) AS String) AS `status`,
    CAST(if(cells.c2.2 = 'explicit_value', reinterpretAsInt64(reverse(base64URLDecode(cells.c2.5))), NULL) AS Int64) AS `amount_cents`,
    CAST(if(cells.c3.2 = 'explicit_value', base64URLDecode(cells.c3.5), NULL) AS String) AS `items`
FROM (
    SELECT
        arrayFirst(cell -> cell.1 = 0, current.explicit_cells) AS c0,
        arrayFirst(cell -> cell.1 = 1, current.explicit_cells) AS c1,
        arrayFirst(cell -> cell.1 = 2, current.explicit_cells) AS c2,
        arrayFirst(cell -> cell.1 = 3, current.explicit_cells) AS c3
    FROM (
/* Canonical current state; FINAL is intentionally absent. Run the two conflict views as a mandatory preflight. */
WITH selected AS (SELECT generation,promotion_fence FROM boring_cdc.live_generation_v1 WHERE capture_epoch=toUInt64(1)),
dedup AS
(SELECT *,uniqExact(payload_hash) OVER (PARTITION BY capture_epoch,generation,connector_event_id) payload_variants,row_number() OVER (PARTITION BY capture_epoch,generation,connector_event_id,payload_hash ORDER BY connector_event_id) replay_number FROM boring_cdc.event_history_v1 WHERE capture_epoch=toUInt64(1) AND generation=(SELECT generation FROM selected) AND logical_table_id=toFixedString('fc15bdddfdc66ab8d8174e9a8ec104e39d4ce7b5720b5fefb35a4f371f035d02', 64)),
valid AS (SELECT * FROM dedup WHERE payload_variants=1 AND replay_number=1),
exploded0 AS
(SELECT v.canonical_key,cell.1 column_id,cell.2 state,cell.3 type_oid,cell.4 typmod,cell.5 value_base64,tuple(v.lsn_u64,v.origin_rank,v.transaction_ordinal,v.mutation_ordinal,v.connector_event_id) source_version FROM valid AS v ARRAY JOIN v.columns AS cell),
exploded AS
(SELECT *,countIf(state IN ('explicit_null','explicit_value')) OVER (PARTITION BY canonical_key,column_id ORDER BY source_version ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) predecessor_count FROM exploded0),
invalid_toast AS (SELECT count() invalid_count FROM exploded WHERE state='unchanged_toast' AND predecessor_count=0),
guard AS (SELECT throwIf((
            SELECT count() FROM boring_cdc.event_history_v1
            WHERE capture_epoch=toUInt64(1)
              AND generation=(SELECT generation FROM selected)
              AND logical_table_id=toFixedString('fc15bdddfdc66ab8d8174e9a8ec104e39d4ce7b5720b5fefb35a4f371f035d02', 64)
              AND (relation_schema_fingerprint!='e404e11d4f7931976b2b8157e7ee2e4061cc8d64dc8659d7c7af8de2d78f2f96' OR arrayExists(
                  cell -> cell.1>=4 OR if(
                      cell.2='explicit_value',
                      cell.3!=arrayElement([20,25,20,25], toUInt64(cell.1)+1)
                      OR multiIf(
                          cell.3=16, tryBase64URLDecode(cell.5) NOT IN (unhex('00'), unhex('01')),
                          cell.3 IN (20, 21, 23), length(tryBase64URLDecode(cell.5))!=transform(cell.3, [20, 21, 23], [8, 2, 4], 0),
                          false
                      ),
                      cell.3!=0 OR cell.4!=0 OR notEmpty(cell.5)
                  ), columns
              ))
        )>0 OR (SELECT count() FROM boring_cdc.selector_conflicts_v1 WHERE capture_epoch=toUInt64(1))>0 OR (SELECT count() FROM boring_cdc.event_identity_conflicts_v1 WHERE capture_epoch=toUInt64(1) AND generation=(SELECT generation FROM selected))>0 OR (SELECT invalid_count FROM invalid_toast)>0,'BCDC_CH_INTEGRITY_CONFLICT') ok),
latest_operation AS (SELECT canonical_key,argMax(tuple(operation,mutation_kind),tuple(lsn_u64,origin_rank,transaction_ordinal,mutation_ordinal,connector_event_id)) latest_mutation FROM valid GROUP BY canonical_key),
cells AS (SELECT canonical_key,column_id,argMaxIf(tuple(state,type_oid,typmod,value_base64),source_version,state IN ('absent_for_schema','explicit_null','explicit_value')) raw_value FROM exploded GROUP BY canonical_key,column_id),
projected_cells AS (SELECT canonical_key,column_id,if(raw_value.1='absent_for_schema',tuple(if(raw_value.1='absent_for_schema','explicit_null',toString(raw_value.1)),raw_value.2,raw_value.3,if(raw_value.1='absent_for_schema','',raw_value.4)),raw_value) value FROM cells),
rows AS (SELECT o.canonical_key AS canonical_key,o.latest_mutation AS latest_mutation,arraySort(x->x.1,groupArray((c.column_id,c.value.1,c.value.2,c.value.3,c.value.4))) explicit_cells FROM latest_operation o LEFT JOIN projected_cells c ON o.canonical_key=c.canonical_key GROUP BY o.canonical_key,o.latest_mutation)
SELECT canonical_key,explicit_cells FROM rows WHERE (SELECT ok FROM guard)=0 AND latest_mutation.1!='delete' AND latest_mutation.2!='delete'
    ) AS current
) AS cells;

-- S1 scan
SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full WHERE is_deleted=0

-- S1 A1
SELECT status, count() AS orders FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S1 A2
SELECT status, sum(amount_cents) AS cents FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S1 A3
SELECT id, status, amount_cents, lower(hex(MD5(items))) AS items_md5 FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full WHERE is_deleted=0) WHERE id=1

-- S1 A4
SELECT countIf(isNull(items) OR empty(items)) AS null_or_empty FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full WHERE is_deleted=0)

-- S3 scan
SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_current

-- S3 A1
SELECT status, count() AS orders FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_current) GROUP BY status ORDER BY status

-- S3 A2
SELECT status, sum(amount_cents) AS cents FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_current) GROUP BY status ORDER BY status

-- S3 A3
SELECT id, status, amount_cents, lower(hex(MD5(items))) AS items_md5 FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_current) WHERE id=1

-- S3 A4
SELECT countIf(isNull(items) OR empty(items)) AS null_or_empty FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_current)

-- S2 scan
SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full FINAL WHERE is_deleted=0

-- S2 A1
SELECT status, count() AS orders FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full FINAL WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S2 A2
SELECT status, sum(amount_cents) AS cents FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full FINAL WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S2 A3
SELECT id, status, amount_cents, lower(hex(MD5(items))) AS items_md5 FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full FINAL WHERE is_deleted=0) WHERE id=1

-- S2 A4
SELECT countIf(isNull(items) OR empty(items)) AS null_or_empty FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_full FINAL WHERE is_deleted=0)

-- S2n scan
SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_naive FINAL WHERE is_deleted=0

-- S2n A1
SELECT status, count() AS orders FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_naive FINAL WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S2n A2
SELECT status, sum(amount_cents) AS cents FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_naive FINAL WHERE is_deleted=0) GROUP BY status ORDER BY status

-- S2n A3
SELECT id, status, amount_cents, lower(hex(MD5(items))) AS items_md5 FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_naive FINAL WHERE is_deleted=0) WHERE id=1

-- S2n A4
SELECT countIf(isNull(items) OR empty(items)) AS null_or_empty FROM (SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items FROM bench.orders_naive FINAL WHERE is_deleted=0)

-- Active merge sampling

SELECT concat(database,'.',table) AS target, result_part_name,
       toUnixTimestamp64Micro(now64(6)) AS observed_us, num_parts
FROM system.merges WHERE (database, table) IN (('boring_cdc','event_history_v1'),('bench','orders_full'),('bench','orders_naive'))

-- Timed query profiles

SELECT log_comment, toString(type) AS event_type, exception_code, substring(exception, 1, 2000) AS exception_detail,
       memory_usage, read_rows, read_bytes, result_rows, query_duration_ms,
       toUnixTimestamp64Micro(query_start_time_microseconds) AS started_us,
       toUnixTimestamp64Micro(event_time_microseconds) AS finished_us
FROM system.query_log
WHERE type IN ('QueryFinish','ExceptionBeforeStart','ExceptionWhileProcessing')
  AND startsWith(log_comment,'article4-')
  AND initial_user='fixture_admin'
