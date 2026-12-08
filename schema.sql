--
-- PostgreSQL database dump
--

\restrict aVBehgEGP0uHPCQXRuXDsbDuZQ1N3xbeyLiByVDuX8chNId6m0vm0R9UzR6DoHc

-- Dumped from database version 16.16 (Debian 16.16-1.pgdg13+1)
-- Dumped by pg_dump version 16.16 (Debian 16.16-1.pgdg13+1)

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
-- Name: category_sales_summary; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.category_sales_summary (
    category character varying(100) NOT NULL,
    total_orders bigint DEFAULT 0,
    total_quantity bigint DEFAULT 0,
    total_revenue numeric(14,2) DEFAULT 0,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: customer_sales_summary; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.customer_sales_summary (
    customer_id character varying(50) NOT NULL,
    total_orders bigint DEFAULT 0,
    total_revenue numeric(14,2) DEFAULT 0,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: customer_sessions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.customer_sessions (
    session_id character varying(100) NOT NULL,
    customer_id character varying(50),
    session_start timestamp without time zone,
    session_end timestamp without time zone,
    event_count bigint
);


--
-- Name: minute_sales_summary; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.minute_sales_summary (
    window_start timestamp without time zone NOT NULL,
    window_end timestamp without time zone NOT NULL,
    total_orders bigint,
    total_revenue numeric(14,2)
);


--
-- Name: payment_summary; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.payment_summary (
    payment_status character varying(30) NOT NULL,
    total_payments bigint DEFAULT 0,
    total_amount numeric(14,2) DEFAULT 0,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: processed_transactions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.processed_transactions (
    order_id character varying(50) NOT NULL,
    customer_id character varying(50),
    product_id character varying(50),
    category character varying(100),
    quantity integer,
    unit_price numeric(12,2),
    discount_amount numeric(12,2),
    tax_amount numeric(12,2),
    final_payable_amount numeric(12,2),
    payment_id character varying(50),
    payment_method character varying(30),
    payment_status character varying(30),
    event_time timestamp without time zone,
    processed_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: rejected_transactions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.rejected_transactions (
    rejection_id bigint NOT NULL,
    event_id character varying(100),
    event_type character varying(30),
    rejection_reason text,
    raw_data jsonb,
    rejected_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: rejected_transactions_rejection_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

ALTER TABLE public.rejected_transactions ALTER COLUMN rejection_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.rejected_transactions_rejection_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: category_sales_summary category_sales_summary_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.category_sales_summary
    ADD CONSTRAINT category_sales_summary_pkey PRIMARY KEY (category);


--
-- Name: customer_sales_summary customer_sales_summary_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.customer_sales_summary
    ADD CONSTRAINT customer_sales_summary_pkey PRIMARY KEY (customer_id);


--
-- Name: customer_sessions customer_sessions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.customer_sessions
    ADD CONSTRAINT customer_sessions_pkey PRIMARY KEY (session_id);


--
-- Name: minute_sales_summary minute_sales_summary_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.minute_sales_summary
    ADD CONSTRAINT minute_sales_summary_pkey PRIMARY KEY (window_start, window_end);


--
-- Name: payment_summary payment_summary_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.payment_summary
    ADD CONSTRAINT payment_summary_pkey PRIMARY KEY (payment_status);


--
-- Name: processed_transactions processed_transactions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.processed_transactions
    ADD CONSTRAINT processed_transactions_pkey PRIMARY KEY (order_id);


--
-- Name: rejected_transactions rejected_transactions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.rejected_transactions
    ADD CONSTRAINT rejected_transactions_pkey PRIMARY KEY (rejection_id);


--
-- Name: ux_category_sales_cat; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ux_category_sales_cat ON public.category_sales_summary USING btree (category);


--
-- Name: ux_customer_sales_cust; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ux_customer_sales_cust ON public.customer_sales_summary USING btree (customer_id);


--
-- Name: ux_customer_sessions_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ux_customer_sessions_id ON public.customer_sessions USING btree (session_id);


--
-- Name: ux_minute_sales_window; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ux_minute_sales_window ON public.minute_sales_summary USING btree (window_start, window_end);


--
-- Name: ux_payment_summary_status; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ux_payment_summary_status ON public.payment_summary USING btree (payment_status);


--
-- PostgreSQL database dump complete
--

\unrestrict aVBehgEGP0uHPCQXRuXDsbDuZQ1N3xbeyLiByVDuX8chNId6m0vm0R9UzR6DoHc

