--
-- PostgreSQL database dump
--

\restrict dtIS5ddo083fYRscjRskKqI9jyyDjvR8j4DBZCGFfRpcMuVfnoymzar7M8wBMDL

-- Dumped from database version 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1)
-- Dumped by pg_dump version 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: shop-db; Type: DATABASE; Schema: -; Owner: root
--

CREATE DATABASE "shop-db" WITH TEMPLATE = template0 ENCODING = 'UTF8' LOCALE_PROVIDER = libc LOCALE = 'C.UTF-8';


ALTER DATABASE "shop-db" OWNER TO root;

\unrestrict dtIS5ddo083fYRscjRskKqI9jyyDjvR8j4DBZCGFfRpcMuVfnoymzar7M8wBMDL
\encoding SQL_ASCII
\connect -reuse-previous=on "dbname='shop-db'"
\restrict dtIS5ddo083fYRscjRskKqI9jyyDjvR8j4DBZCGFfRpcMuVfnoymzar7M8wBMDL

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: users; Type: TABLE; Schema: public; Owner: root
--

CREATE TABLE public.users (
    id integer,
    name text
);


ALTER TABLE public.users OWNER TO root;

--
-- Data for Name: users; Type: TABLE DATA; Schema: public; Owner: root
--

COPY public.users (id, name) FROM stdin;
1	Ana Silva
2	Bia Souza
\.


--
-- PostgreSQL database dump complete
--

\unrestrict dtIS5ddo083fYRscjRskKqI9jyyDjvR8j4DBZCGFfRpcMuVfnoymzar7M8wBMDL

