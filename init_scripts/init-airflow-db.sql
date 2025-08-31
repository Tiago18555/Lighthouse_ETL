\set ON_ERROR_STOP on
CREATE USER admin_airflow WITH PASSWORD 'admin_airflow';
CREATE DATABASE airflow_db OWNER admin_airflow;