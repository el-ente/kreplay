# Connecting kreplay to a secured cluster

These are standard Kafka client properties. Put them in a file passed with `-c`, or set each one as an environment variable `KREPLAY_KAFKA_<PROPERTY>` (dots as underscores). Values can reference secrets with `${env:NAME}`, `${file:/path/secrets.properties:key}` or `${dir:/run/secrets:name}`, so passwords never need to appear in the file.

Add `bootstrap.servers` to each example.

```properties
# No security
security.protocol=PLAINTEXT

# TLS, server authentication only
security.protocol=SSL
ssl.truststore.location=/etc/kreplay/truststore.p12
ssl.truststore.type=PKCS12
ssl.truststore.password=${env:TRUSTSTORE_PASSWORD}

# Mutual TLS: the truststore above plus a client certificate
security.protocol=SSL
ssl.keystore.location=/etc/kreplay/client.p12
ssl.keystore.type=PKCS12
ssl.keystore.password=${env:KEYSTORE_PASSWORD}
ssl.key.password=${env:KEYSTORE_PASSWORD}

# SASL/PLAIN (use SASL_SSL instead of SASL_PLAINTEXT when the listener uses TLS,
# for example Confluent Cloud or Azure Event Hubs)
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="${env:KAFKA_USER}" password="${env:KAFKA_PASSWORD}";

# SASL/SCRAM (SCRAM-SHA-256 or SCRAM-SHA-512)
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="${env:KAFKA_USER}" password="${env:KAFKA_PASSWORD}";

# SASL/OAUTHBEARER with an OIDC provider (client credentials)
security.protocol=SASL_SSL
sasl.mechanism=OAUTHBEARER
sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler
sasl.oauthbearer.token.endpoint.url=https://idp.example.com/oauth2/token
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
  clientId="${env:OAUTH_CLIENT_ID}" clientSecret="${env:OAUTH_CLIENT_SECRET}";

# SASL/GSSAPI (Kerberos)
security.protocol=SASL_SSL
sasl.mechanism=GSSAPI
sasl.kerberos.service.name=kafka
sasl.jaas.config=com.sun.security.auth.module.Krb5LoginModule required \
  useKeyTab=true storeKey=true keyTab="/etc/kreplay/kreplay.keytab" principal="kreplay@EXAMPLE.COM";
```

Kerberos also needs a `krb5.conf`: pass it with `KREPLAY_OPTS="-Djava.security.krb5.conf=/etc/krb5.conf"`.

**Provider-specific login modules.** Some managed services need a JAR that is not part of the Kafka client, such as Amazon MSK IAM authentication. Put the JAR in the distribution's `ext/` directory (or list it in `KREPLAY_CLASSPATH`) and configure it as its documentation says, for example:

```properties
security.protocol=SASL_SSL
sasl.mechanism=AWS_MSK_IAM
sasl.jaas.config=software.amazon.msk.auth.iam.IAMLoginModule required;
sasl.client.callback.handler.class=software.amazon.msk.auth.iam.IAMClientCallbackHandler
```

Tested against a real broker by the kreplay integration tests: PLAINTEXT, TLS, mutual TLS, SASL/PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 (password from an environment variable), unsecured OAUTHBEARER and SASL_SSL with SCRAM. Not covered by tests: Kerberos, OIDC against a real identity provider and Amazon MSK IAM.
