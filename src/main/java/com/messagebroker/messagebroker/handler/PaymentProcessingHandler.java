package com.messagebroker.messagebroker.handler;

import com.messagebroker.messagebroker.dto.PaymentReceivedEvent;
import com.messagebroker.messagebroker.entity.PaymentProcessingStep;

public abstract class PaymentProcessingHandler {
    protected PaymentProcessingHandler nextHandler;

    public void setNext(PaymentProcessingHandler nextHandler) {
        this.nextHandler = nextHandler;
    }

    public final void handle(PaymentReceivedEvent event, PaymentProcessingStep step) {
        executeStep(event, step);
        
        if (nextHandler != null && shouldContinue(step)) {
            nextHandler.handle(event, step);
        }
    }

    protected abstract void executeStep(PaymentReceivedEvent event, PaymentProcessingStep step);

    protected boolean shouldContinue(PaymentProcessingStep step) {
        return step.getStatus().equals("PROCESSING");
    }
}
