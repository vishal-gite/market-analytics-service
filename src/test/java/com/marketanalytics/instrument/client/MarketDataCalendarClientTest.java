package com.marketanalytics.instrument.client;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.time.LocalDate;
import java.time.LocalTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class MarketDataCalendarClientTest {

    @Test
    void resolvesSettlementUsingServiceOneScheduleContract() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://market-data");
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        server.expect(requestTo("http://market-data/api/v1/calendar/schedule/NSE_FNO?date=2026-01-29"))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withSuccess("""
                        {"date":"2026-01-29","segment":"NSE_FNO","state":"REGULAR_TRADING",
                         "isTradingDay":true,"tradingStart":"09:15:00","tradingEnd":"15:30:00"}
                        """, MediaType.APPLICATION_JSON));
        MarketDataCalendarClient client = new MarketDataCalendarClient(builder.build());

        assertEquals(
                LocalTime.of(15, 30),
                client.resolveExpirySettlementTimestamp(LocalDate.of(2026, 1, 29)).toLocalTime()
        );
        server.verify();
    }

    @Test
    void resolvesHolidayExpiryThroughServiceOneInsteadOfAssumingAWeekday() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://market-data");
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        server.expect(requestTo("http://market-data/api/v1/calendar/schedule/NSE_FNO?date=2026-01-26"))
                .andRespond(withSuccess("""
                        {"date":"2026-01-26","segment":"NSE_FNO","state":"CLOSED",
                         "isTradingDay":false,"tradingStart":"09:15:00","tradingEnd":"15:30:00"}
                        """, MediaType.APPLICATION_JSON));
        server.expect(requestTo("http://market-data/api/v1/calendar/expiry/resolve?theoreticalExpiry=2026-01-26&segment=NSE_FNO"))
                .andRespond(withSuccess("""
                        {"segment":"NSE_FNO","theoreticalExpiry":"2026-01-26",
                         "actualSettlementExpiry":"2026-01-27","wasAdjustedForHoliday":true}
                        """, MediaType.APPLICATION_JSON));
        server.expect(requestTo("http://market-data/api/v1/calendar/schedule/NSE_FNO?date=2026-01-27"))
                .andRespond(withSuccess("""
                        {"date":"2026-01-27","segment":"NSE_FNO","state":"REGULAR_TRADING",
                         "isTradingDay":true,"tradingStart":"09:15:00","tradingEnd":"15:30:00"}
                        """, MediaType.APPLICATION_JSON));
        MarketDataCalendarClient client = new MarketDataCalendarClient(builder.build());

        assertEquals(
                LocalDate.of(2026, 1, 27),
                client.resolveExpirySettlementTimestamp(LocalDate.of(2026, 1, 26)).toLocalDate()
        );
        server.verify();
    }
}
