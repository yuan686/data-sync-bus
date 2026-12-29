package com.datasync.common.support;

import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;
import org.xml.sax.ErrorHandler;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;
import org.xml.sax.SAXParseException;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 从 classpath 的 XML 资源读取静态 SQL 文本，供不使用 MyBatis 的轻量模块把 SQL
 * 集中在 XML 中维护，避免在 Java 代码里拼写 SQL。
 *
 * <p>XML 结构：根节点下每个 {@code <sql id="名称">SQL 文本</sql>} 对应一条语句，
 * 同一文件内 id 不能重复。解析关闭 DOCTYPE 与外部实体，避免 XXE。</p>
 *
 * @author yuan686
 */
public final class XmlSql {

    private static final String SQL_TAG = "sql";
    private static final String ID_ATTRIBUTE = "id";

    private XmlSql() {
    }

    /**
     * 读取并解析 SQL XML 资源。
     *
     * @param resource classpath 路径
     * @return SQL 名称到 SQL 文本的不可变映射，按文件中的出现顺序
     * @throws IllegalStateException 资源缺失、XML 非法、缺少或重复 id
     */
    public static Map<String, String> load(String resource) {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader == null) {
            loader = XmlSql.class.getClassLoader();
        }
        try (InputStream source = loader.getResourceAsStream(resource)) {
            if (source == null) {
                throw new IllegalStateException("读取 SQL XML 失败：" + resource);
            }
            DocumentBuilder builder = newBuilder();
            InputSource input = new InputSource(source);
            input.setSystemId(resource);
            Document document = builder.parse(input);
            NodeList nodes = document.getElementsByTagName(SQL_TAG);
            Map<String, String> statements = new LinkedHashMap<>();
            for (int i = 0; i < nodes.getLength(); i++) {
                Element element = (Element) nodes.item(i);
                String id = element.getAttribute(ID_ATTRIBUTE);
                if (id == null || id.isBlank()) {
                    throw new IllegalStateException("SQL XML " + resource + " 存在缺少 id 的 <sql> 节点");
                }
                String text = element.getTextContent().trim();
                if (text.isEmpty()) {
                    throw new IllegalStateException("SQL XML " + resource + " 的 <sql id=\"" + id + "\"> 内容为空");
                }
                if (statements.put(id, text) != null) {
                    throw new IllegalStateException("SQL XML " + resource + " 存在重复的 id：" + id);
                }
            }
            if (statements.isEmpty()) {
                throw new IllegalStateException("SQL XML " + resource + " 没有定义任何 <sql> 节点");
            }
            return Collections.unmodifiableMap(statements);
        } catch (IOException | ParserConfigurationException | SAXException e) {
            throw new IllegalStateException("读取 SQL XML 失败：" + resource, e);
        }
    }

    private static DocumentBuilder newBuilder() throws ParserConfigurationException {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
        factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
        factory.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
        factory.setXIncludeAware(false);
        factory.setExpandEntityReferences(false);
        factory.setNamespaceAware(false);
        DocumentBuilder builder = factory.newDocumentBuilder();
        builder.setErrorHandler(new ErrorHandler() {
            @Override
            public void warning(SAXParseException exception) {
            }

            @Override
            public void error(SAXParseException exception) throws SAXException {
                throw exception;
            }

            @Override
            public void fatalError(SAXParseException exception) throws SAXException {
                throw exception;
            }
        });
        return builder;
    }
}
