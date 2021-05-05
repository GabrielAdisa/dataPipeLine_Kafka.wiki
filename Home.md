## This wiki page contains the solution to the assignment stated below:


Follow the Kafka tutorial https://docs.confluent.io/platform/current/quickstart/ce-docker-quickstart.html#step-3-install-a-ak-connector-and-generate-sample-data

1. Create a github repository with a wiki.
2. Create your own use case.
   Either use the provided generators or create your own.
3. Present your business case : the problem you want to solve (10 points).
4. Create 2 KTable and 2 KStream (explanations & queries & screen capture)  (20 points).
5. Document all you did in the wiki.

##
## Solution

### 1. Create your own use case

I shall be looking at the clickstream and clickstream_users schemas rather than the ones specified (pageviews and users) in the quickstart tutorial provided above.
The kafka topics for both schemas are created by following the illustration of this [create a kafka topic](https://docs.confluent.io/platform/current/quickstart/ce-docker-quickstart.html#step-2-create-ak-topics) link.

A screenshot of the topic is shown below:

![Details of clickstream topic](https://github.com/GabrielAdisa/dataPipeLine_Kafka/blob/main/images/clickstream_topic.png)


Similarly, a screenshot of the clickstream_user topic is shown below:

![Details of clickstream_users topic](https://github.com/GabrielAdisa/dataPipeLine_Kafka/blob/main/images/clickstream_users_topic.png)

In similar fashion, the appropriate generators are created for both topics by following the link provided in the question above.

The settings for both data generators (datagen-clickstream and datagen-clickstream_users) are shown below:

![datagen-clickstream screenshot](https://github.com/GabrielAdisa/dataPipeLine_Kafka/blob/main/images/datagen-clickstream.png)

![datagen-clickstream_users screenshot](https://github.com/GabrielAdisa/dataPipeLine_Kafka/blob/main/images/datagen-clickstream_users.png)


### Present your business case : the problem you want to solve

I want to find the details of users in the stream - CLICKSTREAM - that have consumed the most data. This would help to ensure that High Value Customers (HVC) are identified and treated carefully and specially to avoid churn.

I also want to identify dubious transactions made by invalid users (users with userid less than 0). This could help the organization trace fraudulent transactions.


### Create 2 KTable and 2 KStream (explanations & queries & screen capture)

The CLICKSTREAM_USERS table and the CLICKSTREAM stream are both created using **ksqlDB**

The code below is used for the table creation.

`CREATE TABLE CLICKSTREAM_USERS
   (USER_ID INT PRIMARY KEY, 
   USERNAME VARCHAR,
   REGISTERED_AT BIGINT,
   FIRST_NAME VARCHAR,
   LAST_NAME VARCHAR,
   CITY VARCHAR,
   LEVEL VARCHAR)
WITH (KAFKA_TOPIC='CLICKSTREAM_USERS', VALUE_FORMAT='AVRO');`

Below is the screenshot of the result.

![clickstream_users_table.png](https://github.com/GabrielAdisa/dataPipeLine_Kafka/blob/main/images/clickstream_users_table.png)

While the CLICKSTREAM stream is created by running the code below on **ksqlDB**

`CREATE STREAM CLICKSTREAM
   (IP VARCHAR, 
   USERID INT,
   REMOTE_USER VARCHAR,
   TIME VARCHAR,
   _TIME BIGINT,
   REQUEST VARCHAR,
   STATUS VARCHAR,
   BYTES VARCHAR,
   REFERRER VARCHAR,
   AGENT VARCHAR
   )
WITH (KAFKA_TOPIC='CLICKSTREAM', VALUE_FORMAT='AVRO');`

Below is the screenshot of the result.

![clickstream_stream.png](https://github.com/GabrielAdisa/dataPipeLine_Kafka/blob/main/images/clickstream_stream.png)

To provide the answer to my first business case, I created a persistent query that sums the BYTES for each IP, USERID and REQUEST combination in a tumbling window of every hour (3600 second) when the sum is greater than 15,000. Because the procedure is grouping and summing, the result is now a table, rather than a stream. Results from this query are written to a Kafka topic called **HIGHVALCUSTOMER**.

The code is presented below:

`CREATE TABLE HighValCustomer
AS SELECT  IP, USERID,  REQUEST,  SUM(cast(BYTES as INT)) AS TOTAL_DATA   FROM CLICKSTREAM
WINDOW TUMBLING (size 3600 second)
GROUP BY IP, USERID,  REQUEST
having SUM(cast(BYTES as INT)) > 15000
EMIT CHANGES;`

The screenshot is also highlighted below:

![highValueCustomer.png](https://github.com/GabrielAdisa/dataPipeLine_Kafka/blob/main/images/highValueCustomer.png)

The screenshot of the topic generated with populated values is also shown below:

![hvc_topic.png](https://github.com/GabrielAdisa/dataPipeLine_Kafka/blob/main/images/hvc_topic.png)

To answer my second business case, I created a persistent query (as a stream) that filters the CLICKSTREAM stream for users with invalid userid. The results from this query are written to the Kafka **DUBIOUS_TRANSACTIONS** topic.

`CREATE STREAM DUBIOUS_TRANSACTIONS
AS SELECT IP,  USERID , REQUEST, STATUS, BYTES, AGENT FROM CLICKSTREAM 
WHERE USERID < 0
EMIT CHANGES;`

The screenshot is also highlighted below:

![dubious_stream.png](https://github.com/GabrielAdisa/dataPipeLine_Kafka/blob/main/images/dubious_stream.png)

The screenshot of the topic generated with populated values is also shown below:

![dubious_topic.png](https://github.com/GabrielAdisa/dataPipeLine_Kafka/blob/main/images/dubious_topic.png)