CREATE DATABASE IF NOT EXISTS support_call_centre;
USE support_call_centre;

CREATE TABLE IF NOT EXISTS employees (
    employee_id  INT          NOT NULL AUTO_INCREMENT,
    full_name    VARCHAR(120) NOT NULL,
    team         VARCHAR(80)  NOT NULL,
    role         VARCHAR(80)  NOT NULL,
    hire_date    DATE         NOT NULL,
    email        VARCHAR(150) NOT NULL,
    is_active    TINYINT(1)   NOT NULL DEFAULT 1,
    PRIMARY KEY (employee_id)
);

CREATE TABLE IF NOT EXISTS calls (
    call_id      VARCHAR(36)  NOT NULL,
    employee_id  INT          NOT NULL,
    call_time    DATETIME     NOT NULL,
    phone        VARCHAR(20)  NOT NULL,
    direction    ENUM('inbound','outbound') NOT NULL,
    status       ENUM('answered','missed','voicemail','transferred') NOT NULL,
    created_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (call_id),
    KEY idx_calls_call_time (call_time),
    KEY idx_calls_employee  (employee_id),
    CONSTRAINT fk_calls_employee FOREIGN KEY (employee_id)
        REFERENCES employees (employee_id) ON DELETE RESTRICT
);
