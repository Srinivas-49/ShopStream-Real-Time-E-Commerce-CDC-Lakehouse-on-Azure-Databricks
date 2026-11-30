# Databricks notebook source
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("eventhubs_namespace", "evh-shopstream-dev")
ENV = dbutils.widgets.get("env")
NAMESPACE = dbutils.widgets.get("eventhubs_namespace")
SCOPE = "shopstream-kv"

def get_credential():
    try:
        return dbutils.credentials.getServiceCredentialsProvider("shopstream-sql")
    except Exception:
        from azure.identity import ClientSecretCredential
        return ClientSecretCredential(dbutils.secrets.get(SCOPE, "sp-tenant-id"),
                                      dbutils.secrets.get(SCOPE, "sp-client-id"),
                                      dbutils.secrets.get(SCOPE, "sp-client-secret"))

# COMMAND ----------

token = get_credential().get_token("https://database.windows.net/.default").token
url = (f"jdbc:sqlserver://{dbutils.secrets.get(SCOPE, 'azsql-host')}:1433;database=sql-shopstream-{ENV};"
       "encrypt=true;trustServerCertificate=false;hostNameInCertificate=*.database.windows.net;loginTimeout=60;")
display(spark.read.format("jdbc").option("url", url)
        .option("accessToken", token)
        .option("query", "SELECT SUSER_SNAME() AS logged_in_as, COUNT(*) AS suppliers FROM dbo.suppliers")
        .load())

# COMMAND ----------

tenant = dbutils.secrets.get(SCOPE, "sp-tenant-id")
client_id = dbutils.secrets.get(SCOPE, "sp-client-id")
client_secret = dbutils.secrets.get(SCOPE, "sp-client-secret")

oauth_options = {
    "kafka.bootstrap.servers": f"{NAMESPACE}.servicebus.windows.net:9093",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "OAUTHBEARER",
    "kafka.sasl.jaas.config": (
        "kafkashaded.org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required "
        f'clientId="{client_id}" clientSecret="{client_secret}" '
        f'scope="https://{NAMESPACE}.servicebus.windows.net/.default" ssl.protocol="SSL";'),
    "kafka.sasl.oauthbearer.token.endpoint.url": f"https://login.microsoft.com/{tenant}/oauth2/v2.0/token",
    "kafka.sasl.login.callback.handler.class":
        "kafkashaded.org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler",
}

df = (spark.read.format("kafka").options(**oauth_options)
      .option("subscribe", "clickstream")
      .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
print(df.count(), "messages read from Event Hubs with OAuth - no connection string used")
