package dev.miniexchange.infrastructure.config;

import java.beans.PropertyEditorSupport;
import java.util.List;
import java.util.regex.Pattern;
import org.springframework.http.MediaType;
import org.springframework.web.accept.ContentNegotiationStrategy;
import org.springframework.web.accept.HeaderContentNegotiationStrategy;
import org.springframework.web.bind.WebDataBinder;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.InitBinder;
import org.springframework.web.servlet.config.annotation.ContentNegotiationConfigurer;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/** What section 5.1 needs from Spring for every endpoint. ControllerAdvice makes Spring call the InitBinder method. */
@ControllerAdvice
public class WebConfig implements WebMvcConfigurer {

    /**
     * Every reply is JSON in UTF-8, also when the client names another charset. Otherwise Spring finds out only after
     * the use case that it cannot write that charset. The order is stored then, and the client never learns it.
     */
    @Override
    public void configureContentNegotiation(ContentNegotiationConfigurer negotiation) {
        ContentNegotiationStrategy accept = new HeaderContentNegotiationStrategy();
        negotiation.strategies(List.of(
                request -> accept.resolveMediaTypes(request).stream().map(WebConfig::withoutCharset).toList()));
    }

    /**
     * Otherwise 0x53, #53, +83, 083 and "8 3" are the number 83, and a typing error cancels another order. A converter
     * is not enough: when it refuses a text, Spring tries its own editor, and that one is not strict.
     */
    @InitBinder
    public void acceptOnlyPlainNumbers(WebDataBinder pathOrQuery) {
        pathOrQuery.registerCustomEditor(long.class, new PlainNumberEditor());
    }

    private static MediaType withoutCharset(MediaType type) {
        return type.getCharset() == null
                ? type
                : new MediaType(type.getType(), type.getSubtype(), type.getQualityValue());
    }

    private static final class PlainNumberEditor extends PropertyEditorSupport {

        private static final Pattern PLAIN_NUMBER = Pattern.compile("0|-?[1-9][0-9]*");

        @Override
        public void setAsText(String text) {
            if (!PLAIN_NUMBER.matcher(text).matches()) {
                throw new IllegalArgumentException("Not a plain whole number");
            }
            setValue(Long.valueOf(text));
        }
    }
}
