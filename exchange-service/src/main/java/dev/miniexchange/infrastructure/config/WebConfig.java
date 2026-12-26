package dev.miniexchange.infrastructure.config;

import java.util.List;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.web.accept.ContentNegotiationStrategy;
import org.springframework.web.accept.HeaderContentNegotiationStrategy;
import org.springframework.web.servlet.config.annotation.ContentNegotiationConfigurer;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/** What section 5.1 needs from Spring for every endpoint. */
@Configuration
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

    private static MediaType withoutCharset(MediaType type) {
        return type.getCharset() == null
                ? type
                : new MediaType(type.getType(), type.getSubtype(), type.getQualityValue());
    }
}
