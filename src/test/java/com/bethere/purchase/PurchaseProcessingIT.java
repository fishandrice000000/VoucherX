package com.bethere.purchase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

/** 使用真实旧版表和真实 Flyway 验证合表切换条件。 */
@Testcontainers
class PurchaseProcessingIT {
    /** 只在隔离容器内制造未排空状态和修复测试迁移历史。 */
    @Container
    static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0");

    /** 先拒绝有未决申请的切换，排空后迁移成功、失败和历史关闭三种记录。 */
    @Test
    void requiresDrainedLedgerAndPreservesOriginalResults() {
        var source = new DriverManagerDataSource(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
        var db = new JdbcTemplate(source);
        Flyway.configure().dataSource(source).target("4").load().migrate();
        db.update("INSERT INTO organizer VALUES (1,'测试')");
        db.update("INSERT INTO audience_account VALUES (1,'观众')");
        db.update("""
                INSERT INTO ticket_session(id,organizer_id,publish_request_no,name,price_cents,total_quantity,
                    bucket_count,sale_start,sale_end,admission_start,admission_end,reservation_version,entry_state)
                VALUES (1,1,'1','测试',500,1,1,0,100,0,200,1,'OPEN')
                """);
        db.update("INSERT INTO inventory_bucket VALUES(1,0,0)");
        db.update(
                """
                        INSERT INTO purchase_request(request_id,session_id,account_id,reservation_version,arrived_at,accepted_at,
                               status,next_retry_at,completed_at,failure_reason,winning_request_id)
                        VALUES (UNHEX(LPAD('1',32,'0')),1,1,1,1,2,'SUCCEEDED',NULL,3,NULL,NULL),
                               (UNHEX(LPAD('2',32,'0')),1,1,1,1,2,'PENDING',4,NULL,NULL,NULL),
                               (UNHEX(LPAD('3',32,'0')),1,1,1,NULL,NULL,'CLOSED',NULL,3,NULL,NULL)
                        """);
        db.update("""
                INSERT INTO ticket_order(id,purchase_request_id,account_id,session_id,source_bucket_no,price_cents,
                                         locked_at,payment_window_seconds,payment_deadline,status)
                VALUES(41,UNHEX(LPAD('1',32,'0')),1,1,0,500,3,10,13,'AWAITING_PAYMENT')
                """);
        var migration = Flyway.configure().dataSource(source).load();
        assertThatThrownBy(migration::migrate).isInstanceOf(FlywayException.class)
                .hasStackTraceContaining("ck_c2_requires_drained_matching_orders");
        assertThat(db.queryForObject("SELECT COUNT(*) FROM purchase_request", Long.class)).isEqualTo(3);
        db.update("""
                UPDATE purchase_request SET status='FAILED',failure_reason='ALREADY_ORDERED',
                     winning_request_id=UNHEX(LPAD('1',32,'0')),completed_at=4,next_retry_at=NULL WHERE status='PENDING'
                """);
        migration.repair();
        migration.migrate();
        assertThat(db.queryForList("SELECT status FROM ticket_order ORDER BY purchase_request_id", String.class))
                .containsExactly("AWAITING_PAYMENT", "LOCK_FAILED", "REQUEST_CLOSED");
        assertThat(db.queryForList("SELECT id FROM ticket_order WHERE qualification=1", Long.class))
                .containsExactly(41L);
        assertThat(db.queryForObject(
                "SELECT COUNT(*) FROM ticket_order WHERE winning_request_id=UNHEX(LPAD('1',32,'0')) AND legacy_accepted_at=2 AND lock_decided_at=4 AND source_bucket_no IS NULL",
                Long.class)).isOne();
        assertThat(db.queryForList("SHOW TABLES LIKE 'purchase_request'")).isEmpty();
    }
}
