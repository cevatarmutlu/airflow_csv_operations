create_queries = """
/*
 * ODS CREATE QUERIES
 * */

CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;

CREATE TABLE IF NOT EXISTS ods.brands (
	"Brand" varchar(50) NULL,
	"Sku" varchar(50) NULL
);

CREATE TABLE IF NOT EXISTS ods.customers (
	order_no varchar(50) NULL,
	"Customer" varchar(50) NULL,
	"Bolge" varchar(50) NULL
);

CREATE TABLE IF NOT EXISTS ods.itemcategories (
	item_category varchar(50) NULL,
	"name" varchar(50) NULL
);

CREATE TABLE IF NOT EXISTS ods.merchants (
	"MerchantNo" varchar(50) NULL,
	"MerchantName" varchar(50) NULL
);

CREATE TABLE IF NOT EXISTS ods.orders (
	"BuyingCategory" varchar(50) NULL,
	"OrderNo" varchar(50) NULL,
	"Sku" varchar(50) NULL,
	item_category varchar(50) NULL,
	"MerchantNo" varchar(50) NULL,
	"Update_Date" varchar(50) NULL,
	"Sales" varchar(50) NULL,
	"Pcs" varchar(50) NULL,
	"ReturnSales" varchar(50) NULL,
	"CancelSales" varchar(50) NULL
);

/*STG CREATE QUERIES*/

CREATE TABLE IF NOT EXISTS stg.item_category (
	item_category_id 	VARCHAR(10) PRIMARY KEY,
	item_catagory_name 	VARCHAR(30) NOT NULL
);

CREATE TABLE IF NOT EXISTS stg.buying_category (
	buying_category_id bigserial PRIMARY KEY,
	buying_category_name VARCHAR(40) UNIQUE
);

CREATE TABLE IF NOT EXISTS stg.merchant (
	merchant_id VARCHAR(30) PRIMARY KEY,
	merchant_name VARCHAR(30) NOT NULL,
	item_category_id VARCHAR(10) REFERENCES stg.item_category(item_category_id)
);

CREATE TABLE IF NOT EXISTS stg.brand (
	brand_id bigserial PRIMARY KEY,
	brand_name VARCHAR(30) UNIQUE
);

CREATE TABLE IF NOT EXISTS stg.customer (
	customer_id bigserial PRIMARY KEY,
	customer_name VARCHAR(30) UNIQUE
);

CREATE TABLE IF NOT EXISTS stg.region (
	region_id bigserial PRIMARY KEY,
	region_name VARCHAR(44) UNIQUE
);

CREATE TABLE IF NOT EXISTS stg.product (
	product_id VARCHAR(30) PRIMARY KEY,
	brand_id bigint REFERENCES stg.brand(brand_id),
	buying_category_id bigint REFERENCES stg.buying_category(buying_category_id)
);

CREATE TABLE IF NOT EXISTS stg."order" (
	order_id VARCHAR(30) PRIMARY KEY,
	customer_id BIGINT REFERENCES stg.customer(customer_id),
	all_sales NUMERIC NOT NULL,
	all_return_sales NUMERIC NOT NULL,
	all_cancel_sales NUMERIC NOT NULL,
	all_calculated_sales NUMERIC NOT NULL,
	all_gross_sales NUMERIC NOT NULL,
	all_pcs bigint NOT NULL,
	idate TIMESTAMP,
	udate TIMESTAMP
);

CREATE TABLE IF NOT EXISTS stg.order_details (
	order_details_id bigserial PRIMARY KEY,
	order_id VARCHAR(30) REFERENCES stg.order(order_id),
	product_id VARCHAR(30) REFERENCES stg.product(product_id),
	merchant_id VARCHAR(30) REFERENCES stg.merchant(merchant_id),
	pcs INT,
	sales NUMERIC,
	return_sales NUMERIC,
	cancel_sales NUMERIC,
	calculated_sales NUMERIC,
	gross_sales NUMERIC,
	update_date TIMESTAMP
);

CREATE TABLE IF NOT EXISTS stg.order_region (
	order_region bigserial PRIMARY KEY,
	order_id VARCHAR(30) REFERENCES stg.order(order_id),
	region_id bigint REFERENCES stg.region(region_id)
);

------- DWH CREATE QUERIES

CREATE TABLE IF NOT EXISTS dwh."order" (
	order_id VARCHAR(30) PRIMARY KEY,
	customer_name VARCHAR(30) NOT NULL,
	all_sales NUMERIC NOT NULL,
	all_return_sales NUMERIC NOT NULL,
	all_cancel_sales NUMERIC NOT NULL,
	all_calculated_sales NUMERIC NOT NULL,
	all_gross_sales NUMERIC NOT NULL,
	all_pcs bigint NOT NULL,
	idate TIMESTAMP,
	udate TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dwh.order_details (
	order_details_id bigserial PRIMARY KEY,
	order_id VARCHAR(30) REFERENCES dwh.order(order_id),
	product_id VARCHAR(30),
	brand_name VARCHAR(30) NOT NULL,
	buying_category_name VARCHAR(40) NOT NULL,
	merchant_name VARCHAR(30) NOT NULL,
	item_category_name VARCHAR(30) NOT NULL,
	pcs INT,
	sales NUMERIC,
	return_sales NUMERIC,
	cancel_sales NUMERIC,
	calculated_sales NUMERIC,
	gross_sales NUMERIC,
	update_date TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dwh.order_region (
	order_region bigserial PRIMARY KEY,
	order_id VARCHAR(30) REFERENCES stg.order(order_id),
	region_name VARCHAR(44)
);
"""

drop_queries = """
DROP TABLE ods.brands CASCADE;
DROP TABLE ods.customers CASCADE;
DROP TABLE ods.itemcategories CASCADE;
DROP TABLE ods.merchants CASCADE;
DROP TABLE ods.orders CASCADE;
DROP TABLE stg.item_category CASCADE;
DROP TABLE stg.buying_category CASCADE;
DROP TABLE stg.merchant CASCADE;
DROP TABLE stg.brand CASCADE;
DROP TABLE stg.customer CASCADE;
DROP TABLE stg.region CASCADE;
DROP TABLE stg.product CASCADE;
DROP TABLE stg."order" CASCADE;
DROP TABLE stg.order_details CASCADE;
DROP TABLE stg.order_region CASCADE;
DROP TABLE dwh."order" CASCADE;
DROP TABLE dwh.order_details CASCADE;
DROP TABLE dwh.order_region CASCADE;
"""