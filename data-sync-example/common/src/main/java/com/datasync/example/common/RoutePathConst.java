package com.datasync.example.common;

/**
 * 示例服务对外 HTTP 路径常量，接口与联调脚本统一引用。
 *
 * @author yuan686
 */
public final class RoutePathConst {

    /** 商品资源路径。 */
    public static final String PRODUCTS = "/api/v1/products";
    /** 商品详情资源路径。 */
    public static final String PRODUCT_DETAILS = "/api/v1/product-details";
    /** 手动重发路径。 */
    public static final String REPUBLISH = "/api/v1/republish";

    private RoutePathConst() {
    }
}
