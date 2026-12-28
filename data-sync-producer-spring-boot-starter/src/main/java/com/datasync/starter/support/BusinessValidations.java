package com.datasync.starter.support;

/**
 * 生产端业务校验共用入口，校验失败统一抛出 {@link BusinessException}。
 *
 * @author yuan686
 */
public final class BusinessValidations {

    private BusinessValidations() {
    }

    /**
     * 校验必填字段，异常文案自动拼为「字段名 不能为空」。
     *
     * @param value 待校验值
     * @param label 文案中的字段名
     * @throws BusinessException 值为空
     */
    public static void requireField(Object value, String label) {
        if (value == null) {
            throw new BusinessException(label + " 不能为空");
        }
    }

    /**
     * 校验参数非空，使用调用方指定的完整异常文案。
     *
     * @param value   待校验值
     * @param message 为空时的异常文案
     * @throws BusinessException 值为空
     */
    public static void requireNotNull(Object value, String message) {
        if (value == null) {
            throw new BusinessException(message);
        }
    }

    /**
     * 校验集合内没有空元素。
     *
     * @param values  待校验集合
     * @param message 存在空元素时的异常文案
     * @throws BusinessException 集合含空元素
     */
    public static void requireNoNullElements(Iterable<?> values, String message) {
        for (Object value : values) {
            if (value == null) {
                throw new BusinessException(message);
            }
        }
    }
}
