package com.datasync.common.support;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 XmlSql 读取、去空白与错误处理。
 *
 * @author yuan686
 */
class XmlSqlTest {

    @Test
    void loadsStatementsInOrderAndDecodesEntities() {
        Map<String, String> sql = XmlSql.load("sql/test-sql.xml");

        assertEquals(2, sql.size());
        assertEquals("SELECT id FROM demo WHERE id = ?", sql.get("simple"));
        assertEquals("UPDATE demo SET status = ?\n        WHERE attempts < ? AND is_deleted = 0",
                sql.get("escaped"));
    }

    @Test
    void missingResourceFailsFast() {
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> XmlSql.load("sql/does-not-exist.xml"));
        assertTrue(error.getMessage().contains("does-not-exist.xml"));
    }
}
