-- Product Master AI Demo: ADB standard field dictionary DDL
-- Run this script as the ADB schema owner.

BEGIN
  EXECUTE IMMEDIATE q'[
    CREATE TABLE product_master_field_dict (
      field_code           VARCHAR2(64 CHAR)   NOT NULL,
      display_order        NUMBER(4)            NOT NULL,
      japanese_name        VARCHAR2(200 CHAR)  NOT NULL,
      logical_name         VARCHAR2(500 CHAR)  NOT NULL,
      data_type            VARCHAR2(30 CHAR)   NOT NULL,
      required_flag        CHAR(1)              NOT NULL,
      auto_apply_threshold NUMBER(4,3)          NOT NULL,
      synonyms             CLOB,
      value_hints          VARCHAR2(1000 CHAR),
      description          CLOB,
      created_at           TIMESTAMP            DEFAULT SYSTIMESTAMP NOT NULL,
      updated_at           TIMESTAMP            DEFAULT SYSTIMESTAMP NOT NULL,
      CONSTRAINT product_master_field_dict_pk PRIMARY KEY (field_code),
      CONSTRAINT product_master_field_dict_req_ck CHECK (required_flag IN ('Y', 'N')),
      CONSTRAINT product_master_field_dict_threshold_ck
        CHECK (auto_apply_threshold >= 0 AND auto_apply_threshold <= 1)
    )
  ]';
EXCEPTION
  WHEN OTHERS THEN
    IF SQLCODE != -955 THEN -- ORA-00955: object already exists
      RAISE;
    END IF;
END;
/
