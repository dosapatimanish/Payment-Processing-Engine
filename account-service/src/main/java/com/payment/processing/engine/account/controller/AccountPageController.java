package com.payment.processing.engine.account.controller;

import java.math.BigDecimal;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.validation.BindingResult;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.payment.processing.engine.account.dto.CreateAccountRequest;
import com.payment.processing.engine.account.service.AccountService;
import jakarta.validation.Valid;

/** Browser page for adding test accounts and watching their balances. */
@Controller
public class AccountPageController {

    private final AccountService accounts;

    public AccountPageController(AccountService accounts) {
        this.accounts = accounts;
    }

    @GetMapping("/")
    public String home(Model model) {
        model.addAttribute("account",
                new CreateAccountRequest(null, "INR", new BigDecimal("100000"), new BigDecimal("50000")));
        return page(model);
    }

    @PostMapping("/ui/accounts")
    public String create(@Valid @ModelAttribute("account") CreateAccountRequest account, BindingResult errors,
            Model model, RedirectAttributes redirect) {
        if (errors.hasErrors()) {
            return page(model);
        }
        try {
            accounts.create(account);
        } catch (DataIntegrityViolationException e) {
            model.addAttribute("error", "Account " + account.id() + " already exists");
            return page(model);
        }
        redirect.addFlashAttribute("created", account.id());
        return "redirect:/";
    }

    private String page(Model model) {
        model.addAttribute("accounts", accounts.list());
        return "accounts";
    }
}
