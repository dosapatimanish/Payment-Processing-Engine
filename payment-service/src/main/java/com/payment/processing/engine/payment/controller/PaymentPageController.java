package com.payment.processing.engine.payment.controller;

import java.util.UUID;

import org.slf4j.MDC;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.validation.BindingResult;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.server.ResponseStatusException;

import com.payment.processing.engine.payment.dto.CreatePaymentRequest;
import com.payment.processing.engine.payment.entity.Resolution;
import com.payment.processing.engine.payment.service.PaymentService;
import jakarta.validation.Valid;

/** Browser pages for trying the engine by hand. They use the same service as the REST API. */
@Controller
public class PaymentPageController {

    private final PaymentService service;

    public PaymentPageController(PaymentService service) {
        this.service = service;
    }

    @GetMapping("/")
    public String home(Model model) {
        model.addAttribute("payment", new CreatePaymentRequest("alice", "bob", null, "INR"));
        // One key per form, so submitting the same form twice creates one payment.
        model.addAttribute("idempotencyKey", UUID.randomUUID().toString());
        return page(model);
    }

    @PostMapping("/ui/payments")
    public String create(@Valid @ModelAttribute("payment") CreatePaymentRequest payment, BindingResult errors,
            @RequestParam String idempotencyKey, Model model) {
        model.addAttribute("idempotencyKey", idempotencyKey);
        if (errors.hasErrors()) {
            return page(model);
        }
        // RequestLoggingFilter has put the transaction id on this thread.
        try {
            UUID id = service.create(payment, idempotencyKey, MDC.get("transactionId")).id();
            return "redirect:/ui/payments/" + id;
        } catch (ResponseStatusException e) {
            model.addAttribute("error", e.getReason());
            return page(model);
        }
    }

    @GetMapping("/ui/payments/{id}")
    public String details(@PathVariable UUID id, Model model) {
        model.addAttribute("payment", service.get(id));
        model.addAttribute("steps", service.steps(id));
        model.addAttribute("stuckAt", service.stuckAt(id).map(Enum::name).orElse(null));
        return "payment";
    }

    @GetMapping("/ui/review")
    public String review(Model model) {
        model.addAttribute("payments", service.underReview());
        return "review";
    }

    @PostMapping("/ui/payments/{id}/resolve")
    public String resolve(@PathVariable UUID id, @RequestParam Resolution resolution,
            @RequestParam(defaultValue = "false") boolean checked, Model model) {
        // Saying what the bank did moves or returns money, so the reviewer must have looked.
        if (resolution != Resolution.TRY_AGAIN && !checked) {
            model.addAttribute("error", "Tick the box to confirm you checked with the bank");
            return details(id, model);
        }
        try {
            service.resolve(id, resolution);
        } catch (ResponseStatusException e) {
            model.addAttribute("error", e.getReason());
            return details(id, model);
        }
        return "redirect:/ui/payments/" + id;
    }

    private String page(Model model) {
        model.addAttribute("recent",
                service.list(PageRequest.of(0, 10, Sort.by(Sort.Direction.DESC, "createdAt"))).getContent());
        return "index";
    }
}
