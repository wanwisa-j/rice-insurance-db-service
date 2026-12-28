-- Read-only role the service uses on the rice side. The service can never write here, whatever a request says.
CREATE ROLE rice_reader LOGIN PASSWORD 'rice_reader_pw';
GRANT CONNECT ON DATABASE rice TO rice_reader;
GRANT USAGE ON SCHEMA rice_insurance TO rice_reader;
GRANT USAGE ON SCHEMA public TO rice_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA rice_insurance TO rice_reader;
ALTER ROLE rice_reader SET default_transaction_read_only = on;
