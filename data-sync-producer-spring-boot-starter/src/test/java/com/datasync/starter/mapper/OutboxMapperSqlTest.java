package com.datasync.starter.mapper;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;

import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 校验 outbox 死信统计 SQL 与 {@code markDead} 的逻辑删除语义一致。
 *
 * @author yuan686
 */
class OutboxMapperSqlTest {

    private static final Pattern STATEMENT = Pattern.compile(
            "<(select|update) id=\"(countDead|markDead)\"[\\s\\S]*?</\\1>");

    @Test
    void countDeadIncludesRowsMarkedDeletedByMarkDead() throws Exception {
        String xml = new ClassPathResource("com/datasync/starter/mapper/OutboxMapper.xml")
                .getContentAsString(StandardCharsets.UTF_8);
        String markDead = statement(xml, "markDead");
        String countDead = statement(xml, "countDead");

        assertTrue(markDead.contains("status = 3"));
        assertTrue(markDead.contains("is_deleted = 1"));
        assertTrue(countDead.contains("status = 3"));
        assertFalse(countDead.contains("is_deleted"));
    }

    private static String statement(String xml, String id) {
        Matcher matcher = STATEMENT.matcher(xml);
        while (matcher.find()) {
            if (id.equals(matcher.group(2))) {
                return matcher.group();
            }
        }
        throw new AssertionError("缺少语句: " + id);
    }
}
