package com.datasync.starter.config;

import org.apache.ibatis.builder.xml.XMLMapperBuilder;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactory;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;

/**
 * 注册与 Mapper 接口同包同名的 XML。
 *
 * <p>不依赖 {@code mapper-locations}：可执行包里的通配符通常扫不到依赖 jar，
 * 也扫不到多层包路径。用接口自身的 ClassLoader 定位资源，可以稳定工作。</p>
 *
 * @author yuan686
 */
public final class MapperXmlRegistrar {

    private static final Class<?>[] BUILTIN_MAPPERS = {
            com.datasync.starter.mapper.OutboxMapper.class,
            com.datasync.starter.mapper.AggregateVersionMapper.class,
            com.datasync.starter.mapper.DeadLetterMapper.class,
            com.datasync.starter.republish.RepublishMapper.class
    };

    public MapperXmlRegistrar(SqlSessionFactory sqlSessionFactory) {
        Configuration configuration = sqlSessionFactory.getConfiguration();
        for (Class<?> mapper : configuration.getMapperRegistry().getMappers()) {
            registerIfPresent(configuration, mapper);
        }
        for (Class<?> mapper : BUILTIN_MAPPERS) {
            registerIfPresent(configuration, mapper);
        }
    }

    private static void registerIfPresent(Configuration configuration, Class<?> mapper) {
        String classpath = mapper.getName().replace('.', '/') + ".xml";
        if (configuration.isResourceLoaded(classpath)
                || configuration.isResourceLoaded("namespace:" + mapper.getName())) {
            return;
        }
        URL url = mapper.getResource(mapper.getSimpleName() + ".xml");
        if (url == null) {
            return;
        }
        String resource = url.toExternalForm();
        if (configuration.isResourceLoaded(resource)) {
            return;
        }
        configuration.addLoadedResource(classpath);
        try (InputStream source = url.openStream()) {
            new XMLMapperBuilder(source, configuration, resource, configuration.getSqlFragments()).parse();
        } catch (IOException e) {
            throw new IllegalStateException("加载 Mapper XML 失败：" + mapper.getName(), e);
        }
    }
}
