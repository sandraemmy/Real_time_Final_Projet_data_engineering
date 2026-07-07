USE dbacademy.default;
/*Q1*/
SELECT * FROM bank_fraud LIMIT 10;
SELECT count(*)  from bank_fraud;
select count(customer_id) from bank_fraud;
select count(is_fraud) from bank_fraud where is_fraud = 1;
select avg(is_fraud)* 100 as fraud_percentage from bank_fraud;

/*Q2*/
select country, count(*) as transaction_volume  from bank_fraud group by country order by transaction_volume desc limit 10; 

/*Q3*/
select city, count(*) as highest_transaction from bank_fraud group by city order by highest_transaction desc limit 10;

/*Q5*/
SELECT merchant_category,
    COUNT(*) as total_transactions,
    ROUND((COUNT(*) * 100.0) / SUM(COUNT(*)) OVER(), 2) as percentage
FROM bank_fraud
GROUP BY merchant_category
ORDER BY percentage DESC;
/*Q5b*/
SELECT 
    device_type,
    COUNT(*) as total_transactions,
    ROUND((COUNT(*) * 100.0) / SUM(COUNT(*)) OVER(), 2) as percentage
FROM bank_fraud
GROUP BY device_type
ORDER BY percentage DESC;
/*Q5c*/
SELECT 
    payment_method,
    COUNT(*) as total_transactions,
    ROUND((COUNT(*) * 100.0) / SUM(COUNT(*)) OVER(), 2) as percentage
FROM bank_fraud
GROUP BY payment_method
ORDER BY percentage DESC;

/*Q6 Identify the top 20 customers by SUM(transaction_amount).*/
SELECT customer_id, SUM(transaction_amount)
FROM bank_fraud
GROUP BY customer_id
ORDER BY SUM(transaction_amount) DESC
LIMIT 20;


/*Q7. Calculate average transaction amount by age group:*/
SELECT 
    CASE 
        WHEN customer_age BETWEEN 18 AND 25 THEN '18–25'
        WHEN customer_age BETWEEN 26 AND 35 THEN '26–35'
        WHEN customer_age BETWEEN 36 AND 50 THEN '36–50'
        WHEN customer_age BETWEEN 51 AND 65 THEN '51–65'
        WHEN customer_age > 65 THEN '65+'
        ELSE 'Unknown'
    END AS age_group,
    ROUND(AVG(transaction_amount), 2) AS avg_transaction_amount,
    COUNT(*) AS total_transactions
FROM bank_fraud
GROUP BY age_group
ORDER BY age_group;

/*Q8 Determine which age group has the highest fraud rate.*/
SELECT CASE WHEN customer_age <= 25 THEN '18-25' WHEN customer_age <= 35 THEN '26-35' WHEN customer_age <= 50 THEN '36-50' WHEN customer_age <= 65 THEN '51-65' ELSE '65+' END AS age_group, AVG(is_fraud) * 100 AS fraud_rate FROM bank_fraud GROUP BY age_group ORDER BY fraud_rate DESC LIMIT 1;

/*Q10 Calculate average account balance and credit score by country.*/
SELECT 
    country, 
    ROUND(AVG(account_balance), 2) AS avg_balance, 
    ROUND(AVG(credit_score), 1) AS avg_credit_score
FROM bank_fraud
GROUP BY country
ORDER BY avg_balance DESC;


/*Q11 Calculate fraud rate by Merchant Category.*/
select merchant_category,
       count(*) as total_transactions,
       round(avg(is_fraud) * 100, 2) as fraud_rate_percentage
From bank_fraud
group by merchant_category
order by total_transactions desc;
/*Q12 Determine fraud rate by Payment Method.*/
select payment_method,
       count(*) as total_transactions,
       round(avg(is_fraud) * 100, 2) as fraud_rate_percentage
From bank_fraud
group by payment_method
order by fraud_rate_percentage desc;

/*Q13 Determine fraud rate by Device Type.*/
select 
    device_type,
    count(*) as total_transactions,
    round(avg(is_fraud) * 100, 2) as fraud_rate_percentage
From bank_fraud
group by device_type
order by fraud_rate_percentage desc;

/*Q14 Find the most common fraud type. Output columns:*/
select fraud_type,
       count(*) as count,
       ROUND((COUNT(*) * 100.0) / SUM(COUNT(*)) OVER(), 2) AS percentage
FROM bank_fraud
WHERE is_fraud = 1
GROUP BY fraud_type
ORDER BY count DESC;

/*Q15 Analyze fraud transactions occurring during:*/
SELECT 
    CASE WHEN is_night_transaction = 1 THEN 'Night' ELSE 'Day' END AS time_of_day,
    CASE WHEN is_weekend = 1 THEN 'Weekend' ELSE 'Weekday' END AS period_of_week,
    COUNT(*) AS total_transactions,
    SUM(is_fraud) AS total_frauds,
    ROUND(AVG(is_fraud) * 100, 2) AS fraud_rate_percentage
FROM bank_fraud
GROUP BY time_of_day, period_of_week
ORDER BY fraud_rate_percentage DESC;


/*Q17 Identify customers having more than 3 failed attempts AND Fraud = 1.*/
SELECT 
    customer_id,
    transaction_id,
    failed_attempts,
    pin_changed_recently,
    is_fraud,
    fraud_type
FROM bank_fraud
WHERE failed_attempts > 3 
  AND is_fraud = 1
ORDER BY failed_attempts DESC;

/*Q18 Determine whether recent PIN changes increase fraud probability. Compare:*/
SELECT 
    CASE WHEN pin_changed_recently = 1 THEN 'PIN Changed Recently' ELSE 'No Recent PIN Change' END AS pin_status,
    COUNT(*) AS total_transactions,
    SUM(is_fraud) AS total_frauds,
    ROUND(AVG(is_fraud) * 100, 2) AS fraud_rate_percentage
FROM bank_fraud
GROUP BY pin_changed_recently
ORDER BY pin_changed_recently DESC;

/*Q19 Analyze fraud rates for:
• International Transactions
• Domestic Transactions*/
SELECT 
    CASE WHEN is_international = 1 THEN 'International' ELSE 'Domestic' END AS transaction_type,
    COUNT(*) AS total_transactions,
    SUM(is_fraud) AS total_frauds,
    ROUND(AVG(is_fraud) * 100, 2) AS fraud_rate_percentage
FROM bank_fraud
GROUP BY is_international
ORDER BY fraud_rate_percentage DESC;


/*Q21 Rank customers by transaction value within each country.
Use: RANK()*/
SELECT 
    country,
    customer_id,
    transaction_id,
    transaction_amount,
    is_fraud,
    RANK() OVER (
        PARTITION BY country 
        ORDER BY transaction_amount DESC
    ) AS transaction_rank_within_country
FROM bank_fraud
ORDER BY country ASC, transaction_rank_within_country ASC;



/*Q23 Calculate cumulative transaction amount per customer over time.
Use: SUM() OVER()*/
SELECT 
    customer_id,
    transaction_date,
    transaction_amount,
    SUM(transaction_amount) OVER (
        PARTITION BY customer_id 
        ORDER BY transaction_date
    ) AS cumulative_spent
FROM bank_fraud
ORDER BY customer_id, transaction_date;

/*Q24 Create customer transaction deciles using NTILE(10). Classify customers into: Top 10%
• Top 20%
... based on total transaction value.*/
WITH customer_spending AS (
    SELECT customer_id, SUM(transaction_amount) AS total_spent
    FROM bank_fraud
    GROUP BY customer_id
),
customer_deciles AS (
    SELECT customer_id, total_spent,
           NTILE(10) OVER (ORDER BY total_spent DESC) AS decile
    FROM customer_spending
)
SELECT 
    customer_id,
    ROUND(total_spent, 2) AS total_spent,
    CASE 
        WHEN decile = 1  THEN 'Top 10%'
        WHEN decile = 2  THEN 'Top 20%'
        WHEN decile = 3  THEN 'Top 30%'
        WHEN decile = 4  THEN 'Top 40%'
        WHEN decile = 5  THEN 'Top 50%'
        WHEN decile = 6  THEN 'Top 60%'
        WHEN decile = 7  THEN 'Top 70%'
        WHEN decile = 8  THEN 'Top 80%'
        WHEN decile = 9  THEN 'Top 90%'
        WHEN decile = 10 THEN 'Top 100%'
    END AS customer_tier
FROM customer_deciles
ORDER BY total_spent DESC;